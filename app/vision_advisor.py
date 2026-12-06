"""Vision defect advisor: turns the defects found by the image comparison (and any
manual marks) into an identification + action plan.

Uses the defect catalogue and recent NCR history from the database as evidence and
asks the AI service for the analysis; falls back to rule-based guidance when AI is unavailable.
Advisory only: recommendations are for authorised quality staff, they do not approve
release, change disposition in the MES or close CAPAs.
"""
import json
import re
from datetime import datetime

from .analytics import query
from .config import get_config

# keyword -> (catalogue keywords to match, 5M category, likely cause, actions)
RULES = [
    (("scratch", "line"), ("scratch", "cosmetic"), "METHOD",
     "Abrasive contact during handling, fixture or conveyor transfer.",
     [("Containment", "Quarantine the batch and 100% sort for scratches", "Production supervisor"),
      ("Correction", "Inspect fixtures, trays and conveyor guides for burrs or debris", "Process engineer"),
      ("Prevention", "Add protective film / soft-touch nests and update the handling SOP", "Quality engineer")]),
    (("missing",), ("missing",), "MACHINE",
     "Pick-and-place or assembly step skipped the part (feeder empty, nozzle vacuum loss or program skip).",
     [("Containment", "Stop the station and hold all units since the last good check", "Line leader"),
      ("Correction", "Check feeder supply, nozzle vacuum and placement program for the missing location", "Equipment technician"),
      ("Prevention", "Enable part-presence verification (AOI / sensor) before the next operation", "Process engineer")]),
    (("dent", "burr", "bright"), ("gap", "dent", "burr", "back cover", "frame"), "MACHINE",
     "Tool wear or clamping force out of range during machining / moulding.",
     [("Containment", "Hold the lot and measure the affected feature on 5 consecutive parts", "Quality inspector"),
      ("Correction", "Check tool wear, clamp pressure and fixture alignment; replace worn tooling", "Equipment technician"),
      ("Prevention", "Add tool-life counters and an SPC check on the critical dimension", "Process engineer")]),
    (("dark", "stain", "contamination", "burn"), ("contamination", "clog", "stain"), "ENVIRONMENT",
     "Contamination from adhesive, lubricant, dust or an overheated process step.",
     [("Containment", "Clean and re-inspect the affected units; quarantine the lot", "Production supervisor"),
      ("Correction", "Check dispensing, lubrication points and local cleanliness / ESD logs", "Process engineer"),
      ("Prevention", "Tighten cleanroom checks and add a cleanliness gate before assembly", "Facilities / EHS")]),
    (("crack",), ("crack", "delamination"), "MATERIAL",
     "Material stress or a weak supplier lot cracked under assembly load.",
     [("Containment", "Quarantine the material lot and notify the supplier", "Supplier quality engineer"),
      ("Correction", "Review press-fit / screw torque and the incoming inspection result for the lot", "Quality engineer"),
      ("Prevention", "Raise a supplier corrective action (SCAR) and tighten incoming sampling", "Supplier quality engineer")]),
]
GENERIC = ((), (), "METHOD", "Process deviation at this station.",
           [("Containment", "Hold the affected units for engineering review", "Quality inspector"),
            ("Correction", "Compare the running process with the released work instruction", "Process engineer"),
            ("Prevention", "Add the defect to the station's inspection checklist", "Quality engineer")])


def _rule_for(text):
    t = (text or "").lower()
    for rule in RULES:
        if any(k in t for k in rule[0]):
            return rule
    return GENERIC


def _catalogue():
    try:
        return query("SELECT defect_code, defect_name, defect_category FROM dim_defect_code ORDER BY defect_code")
    except Exception:
        return []


def _match_code(cat, keys):
    for row in cat:
        name = f"{row.get('defect_name', '')} {row.get('defect_category', '')}".lower()
        if any(k in name for k in keys):
            return row
    return None


def _history(codes):
    """Recent NCR evidence for the matched defect codes."""
    if not codes:
        return []
    try:
        return query("""
            SELECT n.defect_code, COUNT(*) AS ncrs_30d,
                   COUNT(*) FILTER (WHERE UPPER(COALESCE(n.capa_status,'')) NOT IN ('CLOSED','VERIFIED')) AS open_capas,
                   MODE() WITHIN GROUP (ORDER BY n.root_cause_category) AS top_root_cause,
                   MODE() WITHIN GROUP (ORDER BY n.containment_action) AS usual_containment
            FROM fact_ncr_capa n
            WHERE n.defect_code = ANY(:codes)
              AND n.opened_ts::timestamp >= (SELECT MAX(opened_ts::timestamp) FROM fact_ncr_capa) - INTERVAL '30 days'
            GROUP BY n.defect_code
        """, {"codes": list(codes)})
    except Exception:
        return []


def advise(payload):
    regions = payload.get("regions") or []
    marks = payload.get("marks") or []
    findings = [{"id": r.get("id"), "type": r.get("type"), "severity": r.get("severity"),
                 "where": r.get("where"), "area_pct": r.get("areaPct"), "source": "auto"} for r in regions]
    findings += [{"id": m.get("id"), "type": m.get("type"), "severity": m.get("severity"),
                  "note": m.get("note") or None, "source": "manual"} for m in marks]

    base = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "machine": payload.get("machine"),
        "part": payload.get("part"),
    }
    if not findings:
        return {**base, "source": "rules", "disposition": "RELEASE",
                "summary": "No defects were found against the golden reference at the current sensitivity.",
                "identified": [], "actions": [
                    {"priority": "LOW", "phase": "Prevention", "title": "Release the unit",
                     "detail": "Unit matches the reference; continue normal sampling.", "owner": "Quality inspector"}],
                "note": None}

    cat = _catalogue()
    # rule-based identification (also used as AI evidence and fallback)
    identified, codes = [], set()
    for f in findings:
        rule = _rule_for(f.get("type"))
        row = _match_code(cat, rule[1]) if rule[1] else None
        if row:
            codes.add(row["defect_code"])
        identified.append({
            "id": f["id"], "defect": f.get("type"), "severity": f.get("severity"),
            "defect_code": row["defect_code"] if row else None,
            "catalogue_name": row["defect_name"] if row else None,
            "root_cause_category": rule[2], "likely_cause": rule[3],
        })
    history = _history(codes)
    sev = [str(f.get("severity") or "").upper() for f in findings]
    disposition = "REJECT" if "CRITICAL" in sev else "REWORK" if "MAJOR" in sev else "HOLD FOR REVIEW"

    seen, rule_actions = set(), []
    for f in findings:
        for phase, title, owner in _rule_for(f.get("type"))[4]:
            if title in seen:
                continue
            seen.add(title)
            prio = "HIGH" if phase == "Containment" else "MEDIUM" if phase == "Correction" else "LOW"
            rule_actions.append({"priority": prio, "phase": phase, "title": title,
                                 "detail": f"For {f['id']} ({f.get('type')}).", "owner": owner})
    order = {"Containment": 0, "Correction": 1, "Prevention": 2}
    rule_actions.sort(key=lambda a: order.get(a["phase"], 3))
    # one action per phase keeps the advice short
    firsts = {}
    for a in rule_actions:
        firsts.setdefault(a["phase"], a)
    rule_actions = list(firsts.values())
    n_c = sev.count("CRITICAL")
    fallback = {
        **base, "source": "rules", "disposition": disposition, "identified": identified,
        "actions": rule_actions[:6], "history": history,
        "summary": f"{len(findings)} defect region(s) found"
                   + (f", {n_c} critical" if n_c else "") + f" on {payload.get('part') or 'the part'}; "
                   f"recommended disposition: {disposition.lower()}.",
    }
    if not get_config().get("domo_token"):
        return {**fallback, "note": "AI service not configured; showing rule-based analysis."}

    evidence = {
        "machine": payload.get("machine"), "part": payload.get("part"),
        "comparison": {"verdict": payload.get("verdict"), "similarity_pct": payload.get("similarity"),
                       "area_changed_pct": payload.get("changed_pct")},
        "findings": findings,
        "defect_catalogue": cat,
        "recent_ncr_history_30d": history,
    }
    prompt = (
        "You are the Quality Management Agent, a quality engineering advisor for smartphone manufacturing "
        "(CNC machining, injection moulding, SMT, final assembly, test). A vision inspection compared a captured "
        "image of the part with its golden reference. Evidence (JSON): "
        f"{json.dumps(evidence, default=str)}\n\n"
        "For EACH finding, identify the defect: pick the closest defect_code from defect_catalogue (or null), the "
        "most likely 5M root-cause category (MANPOWER, MACHINE, MATERIAL, METHOD, ENVIRONMENT) and the likely cause "
        "in max 14 words. Use recent_ncr_history_30d where it applies. Then recommend ONE disposition for the "
        "unit (REJECT, REWORK, HOLD FOR REVIEW or RELEASE) and exactly THREE actions: one Containment, one "
        "Correction, one Prevention, each covering all findings. Summary max 22 words; action titles under 8 words; "
        "action details max 18 words. Do not invent numbers, times or quantities that are not in the evidence. "
        "These are recommendations for authorised quality staff.\n"
        'Return JSON only: {"summary": "<one sentence>", "disposition": "REJECT|REWORK|HOLD FOR REVIEW|RELEASE", '
        '"identified": [{"id": "<finding id>", "defect": "<name>", "defect_code": "<code or null>", '
        '"root_cause_category": "<5M>", "likely_cause": "<one sentence>"}], '
        '"actions": [{"priority": "HIGH|MEDIUM|LOW", "phase": "Containment|Correction|Prevention", '
        '"title": "<short action>", "detail": "<one sentence>", "owner": "<role>"}]}'
    )
    try:
        from .domo_llm import DomoTextLLM
        raw = DomoTextLLM(temperature=0.2, max_tokens=1600).invoke(prompt)
        m = re.search(r"\{.*\}", raw, re.S)
        parsed = json.loads(m.group(0)) if m else {}
        actions = [a for a in parsed.get("actions", []) if isinstance(a, dict) and a.get("title")]
        ident = [i for i in parsed.get("identified", []) if isinstance(i, dict) and i.get("id")]
        if not actions:
            raise ValueError("AI returned no actions")
        sev_by_id = {f["id"]: f.get("severity") for f in findings}
        for i in ident:
            i["severity"] = sev_by_id.get(i["id"])
        for a in actions:
            a["priority"] = str(a.get("priority", "MEDIUM")).upper()
        disp = str(parsed.get("disposition") or disposition).upper()
        if disp not in ("REJECT", "REWORK", "HOLD FOR REVIEW", "RELEASE"):
            disp = disposition
        return {**base, "source": "ai", "summary": parsed.get("summary") or fallback["summary"],
                "disposition": disp, "identified": ident or identified, "actions": actions[:3],
                "history": history, "note": None}
    except Exception as e:
        return {**fallback, "note": f"AI unavailable ({str(e)[:120]}); showing rule-based analysis."}
