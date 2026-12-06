from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from services.quality.models import InspectionLot
from services.quality.store import row, timestamp


def quantities(lots):
    inspected = sum(lot["inspected"] for lot in lots)
    rejected = sum(lot["rejected"] for lot in lots)
    return {
        "lots": len(lots), "inspected": inspected, "accepted": inspected - rejected, "rejected": rejected,
        "rejection_pct": 100 * rejected / inspected if inspected else None,
    }


def breakdown(lots, field):
    groups = defaultdict(list)
    for lot in lots:
        groups[lot[field] or "Unknown"].append(lot)
    return [{"name": name, **quantities(group)} for name, group in sorted(groups.items())]


def defect_trends(lots, zone):
    dates = defaultdict(Counter)
    affected = Counter()
    associations = defaultdict(lambda: defaultdict(Counter))
    for lot in lots:
        day = datetime.fromisoformat(lot["source_timestamp"]).astimezone(zone).date().isoformat()
        dates[day].update(lot["defect_codes"])
        affected.update(lot["defect_codes"])
        for code in lot["defect_codes"]:
            for field in ("product", "machine", "shift", "material_batch"):
                if lot.get(field):
                    associations[code][field][lot[field]] += 1
    return [
        {"code": code, "affected_lots": count, "recurring": count >= 2,
         "associations": {field: [{"name": name, "affected_lots": hits} for name, hits in values.most_common()]
                          for field, values in associations[code].items()},
         "trend": [{"date": day, "affected_lots": counts[code]} for day, counts in sorted(dates.items())]}
        for code, count in sorted(affected.items(), key=lambda entry: (-entry[1], entry[0]))
    ]


@dataclass(frozen=True)
class Thresholds:
    multiplier: float = 2
    absolute_pct: float | None = None

    def __post_init__(self):
        if not 1 < self.multiplier < float("inf"):
            raise ValueError("Spike multiplier must be greater than 1 and finite")
        if self.absolute_pct is not None and not 0 < self.absolute_pct <= 100:
            raise ValueError("Absolute trigger must be greater than 0 and at most 100")

    def assess(self, lot, base):
        actual = 100 * lot["rejected"] / lot["inspected"]
        rate = base["rejection_pct"]
        state = "missing" if rate is None else "zero" if rate == 0 else "available"
        triggers = []
        if rate and actual >= self.multiplier * rate:
            triggers.append("relative")
        if self.absolute_pct is not None and actual >= self.absolute_pct:
            triggers.append("absolute")
        return {
            "rate_pct": actual, "baseline": {**base, "state": state, "days": 28},
            "deviation_pp": actual - rate if rate is not None else None,
            "thresholds": {"multiplier": self.multiplier, "absolute_pct": self.absolute_pct},
            "triggers": triggers,
        }


def evidence_source(record, kind, detail):
    return {"source": kind, "source_id": record["source_id"],
            "source_timestamp": record["source_timestamp"], "detail": detail}


def hypotheses(lot: InspectionLot, history, maintenance, materials):
    result = []
    dimensions = (
        ("machine", "A recurring machine or setup condition may contribute to the rejection pattern."),
        ("shift", "A shared shift condition may contribute to the rejection pattern."),
        ("batch", "A batch-specific condition may contribute to the rejection pattern."),
    )
    for field, statement in dimensions:
        matches = [
            record for record in history if lot.rejected and record["rejected"]
            and getattr(lot, field) and record[field] == getattr(lot, field)
            and (not lot.defect_codes or set(record["defect_codes"]) & set(lot.defect_codes))
        ]
        if matches:
            result.append({
                "hypothesis": statement,
                "evidence": [evidence_source(record, "Inspection history",
                                             f"{record['rejected']}/{record['inspected']} rejected in {record['batch']}.")
                             for record in matches[-5:]],
            })
    start = timestamp(lot.inspection_started_at or lot.source_timestamp)
    end = timestamp(lot.source_timestamp)
    overlapping = [
        event for event in maintenance if event["machine"] == lot.machine
        and timestamp(event["started_at"]) <= end and timestamp(event["ended_at"]) >= start
    ]
    related_material = [
        event for event in materials if event["material_batch"] == lot.material_batch
        and timestamp(event["source_timestamp"]) <= end
        and (not lot.supplier or not event["supplier"] or event["supplier"] == lot.supplier)
    ]
    if overlapping:
        result.append({
            "hypothesis": "Maintenance or restart conditions may have affected this inspection window.",
            "evidence": [evidence_source(event, "Maintenance", event["description"]) for event in overlapping],
        })
    material_failures = [event for event in related_material if event["outcome"] == "fail"]
    if material_failures:
        result.append({
            "hypothesis": "A material-batch condition may have contributed. Check retained samples and traceability.",
            "evidence": [evidence_source(event, "Inventory / Procurement", event["description"])
                         for event in material_failures],
        })
    if not result:
        result.append({
            "hypothesis": "The rejection change may reflect a process or measurement shift. Verify the inspection setup.",
            "evidence": [evidence_source(row(lot), "Inspection lot", f"{lot.rejected}/{lot.inspected} rejected.")],
        })
    return result, {
        "historical_rejections": [
            evidence_source(record, "Inspection history", f"{record['rejected']}/{record['inspected']} rejected.")
            for record in history if record["rejected"]
        ],
        "overlapping_maintenance": overlapping, "material_history": related_material,
        "baseline_from": timestamp(lot.source_timestamp - timedelta(days=28)),
    }


def production_evidence(lot, production, readings, past_capa):
    at = timestamp(lot.source_timestamp)
    start = timestamp(lot.inspection_started_at or lot.source_timestamp - timedelta(hours=24))
    batch_records = [
        evidence_source(record, "Production / MES", record["description"])
        for record in production if record["product"] == lot.product and record["batch"] == lot.batch
        and timestamp(record["source_timestamp"]) <= at
    ][-10:]
    operating_records = [
        {**evidence_source(record, "Machine monitoring",
                           f"{record['parameter']}: {record['value']:g} {record['unit']} ({record['condition']})."),
         "condition": record["condition"]}
        for record in readings if record["machine"] == lot.machine
        and (not record["batch"] or record["batch"] == lot.batch)
        and start <= timestamp(record["source_timestamp"]) <= at
    ][-20:]
    capa_records = [
        evidence_source(record, "Historical QMS CAPA", (
            "Prior confirmed finding for a similar defect: " + record["finding"]
            if record.get("finding_confirmed") and record.get("finding")
            else "Prior closed CAPA for a similar defect."
        ))
        for record in past_capa if record.get("product") == lot.product and record["status"] == "closed"
        and set(record.get("defect_codes", [])) & set(lot.defect_codes)
        and timestamp(record["source_timestamp"]) < at
    ][-5:]
    factors = []
    flagged = [record for record in operating_records if record["condition"] == "out_of_range"]
    if flagged:
        factors.append({"hypothesis": "The recorded operating excursion may be associated with the rejection pattern.",
                        "evidence": flagged})
    if capa_records:
        factors.append({"hypothesis": "The mechanism addressed by earlier corrective action may have recurred.",
                        "evidence": capa_records})
    return factors, {"production": batch_records, "machine_readings": operating_records, "past_capa": capa_records}


def inspection_plan(lot):
    if not lot:
        return []
    categories = " ".join([*(lot.get("defect_codes") or []), lot.get("defect_category") or ""]).lower()
    plans = [
        (("porosity", "blowhole", "shrinkage"), "Have Quality inspect retained castings for internal voids using the approved method."),
        (("dimens", "machining", "alignment"), "Repeat critical dimensional checks with calibrated gauges and compare with first-off samples."),
        (("crack", "surface", "burr"), "Inspect the affected surfaces and edges using the approved visual or nondestructive method."),
        (("leak",), "Repeat the approved leak test and compare failures with a verified reference unit."),
    ]
    checks = [text for keywords, text in plans if any(word in categories for word in keywords)]
    if lot.get("severity") == "critical":
        checks.insert(0, "Escalate immediately to the Quality Manager for containment and disposition review.")
    checks.append("Sample the affected batch and compare results with an unaffected batch using the approved inspection plan.")
    return checks
