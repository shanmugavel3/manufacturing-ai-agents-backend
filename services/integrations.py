"""External department integrations served directly by AG-06 and AG-07.

The hub runs exactly two internal AI agents: AG-06 (Maintenance and Machine Intelligence) and AG-07 (Quality
Intelligence). Production, Master, Logistics, Procurement and Sales are *external* systems / departments. They
receive information from the two agents through three channels, none of which needs another internal agent:

1. The persistent event log (``GET /api/hub/integrations/events``): every event AG-06 / AG-07 publish, with
   unique ids, dedupe keys and correlation ids, readable by an external system with its own cursor.
2. Department notifications (in-app inbox + optional email): Production, Master, Logistics, Procurement, Sales.
3. Read-only contract endpoints (``integrations_api``): Master briefing and underperforming machines (UAT-MN-05),
   production impact per machine, dispatch clearance, supplier IQC statistics and filtered complaint status.

Everything here is read-only or draft-only. Nothing reschedules work orders, ships or releases batches, blocks
suppliers, contacts customers or touches machines.
"""
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select

from services import bus
from services.db import iso, utcnow
from agents.maintenance_agent import cycle_stats, open_tickets
from services.models import (
    Agent, AgentConfiguration, CorrelatedIncident, CustomerComplaint, DowntimeRecord, Machine, MachineAbnormality,
    MachineRiskScore, MachineStatus, QualityHold, SupplierQualityFlag,
)

INTERNAL_AGENTS = ("AG-06", "AG-07")

# Outbound contracts: who receives what, and how. Shown on Settings > Integrations and used by the docs.
CONTRACTS = [
    {"department": "Production", "from": "AG-06", "information": "Machine down / abnormal events and production impact "
     "(affected work orders, CMMS repair estimate only)", "events": ["machine.down", "machine.abnormal",
     "maintenance.ticket.closed"], "endpoint": "GET /integrations/production/impact/{machine_id}"},
    {"department": "Production", "from": "AG-07", "information": "Quality spikes, CAPA drafts and quality holds",
     "events": ["quality.spike.detected", "quality.capa.drafted", "quality.hold.detected", "quality.hold.released"],
     "endpoint": "GET /quality/clearance"},
    {"department": "Master", "from": "AG-06", "information": "Underperforming machines (UAT-MN-05) and plant briefing",
     "events": ["maintenance.underperforming.reported", "incident.created"],
     "endpoint": "GET /master/underperforming, GET /master/briefing"},
    {"department": "Logistics", "from": "AG-07", "information": "Dispatch clearance per batch (CLEARED / NOT CLEARED / "
     "UNKNOWN); only CLEARED may ship", "events": ["quality.hold.detected", "quality.hold.released"],
     "endpoint": "GET /integrations/logistics/clearance"},
    {"department": "Procurement", "from": "AG-07", "information": "Supplier IQC rejection statistics and review flags "
     "(statistics, not root causes)", "events": ["quality.supplier.flagged"],
     "endpoint": "GET /integrations/procurement/suppliers"},
    {"department": "Sales", "from": "AG-07", "information": "Filtered complaint status (no defect details, causes or "
     "supplier names); customers are never contacted by the hub", "events": ["quality.complaint.status"],
     "endpoint": "GET /integrations/sales/complaints"},
]

# Agent configuration defaults that used to belong to the removed Master / Procurement agents.
UNDERPERFORMING_DEFAULTS = {"utilisation_floor_pct": 60, "cycle_deviation_pct": 15, "downtime_hours_7d": 2}
SUPPLIER_DEFAULTS = {"supplier_iqc_threshold_pct": 5, "supplier_min_inspected": 100}

SALES_COMPLAINT_FIELDS = ("ticket_id", "channel", "product_id", "batch_id", "status", "needs_product_match",
                          "received_at", "is_simulated")


def setting(session, agent_id, key, default):
    row = session.query(AgentConfiguration).filter_by(agent_id=agent_id, key=key).first()
    return row.value if row and row.value is not None else default


def latest_risk(session, machine_id):
    return session.scalars(select(MachineRiskScore).where(MachineRiskScore.machine_id == machine_id)
                           .order_by(MachineRiskScore.computed_at.desc()).limit(1)).first()


# =============================================================================== AG-06 -> Master
def underperforming(session):
    """UAT-MN-05: machines meeting an underperformance criterion, computed from AG-06 records only."""
    now = utcnow()
    utilisation_floor = float(setting(session, "AG-06", "utilisation_floor_pct", UNDERPERFORMING_DEFAULTS["utilisation_floor_pct"]))
    cycle_limit = float(setting(session, "AG-06", "cycle_deviation_pct", UNDERPERFORMING_DEFAULTS["cycle_deviation_pct"]))
    downtime_limit = float(setting(session, "AG-06", "downtime_hours_7d", UNDERPERFORMING_DEFAULTS["downtime_hours_7d"]))
    machines = []
    for machine in session.scalars(select(Machine).order_by(Machine.id)).all():
        status = session.get(MachineStatus, machine.id)
        risk = latest_risk(session, machine.id)
        stats = cycle_stats(session, machine, now - timedelta(hours=2), now)
        downtime = session.scalars(select(DowntimeRecord).where(
            DowntimeRecord.machine_id == machine.id, DowntimeRecord.planned.is_(False),
            DowntimeRecord.started_at >= now - timedelta(days=7))).all()
        down_h = sum(((d.ended_at or now) - d.started_at).total_seconds() for d in downtime) / 3600
        tickets = open_tickets(session, machine.id)
        reasons, missing = [], []
        utilisation = status.utilization_pct if status else None
        if utilisation is None:
            missing.append("utilisation")
        elif utilisation < utilisation_floor:
            reasons.append(f"Utilisation {utilisation:.0f}% < {utilisation_floor:.0f}%")
        deviation = stats["deviation_pct"] if stats else None
        if deviation is None:
            missing.append("cycle time (last 2 h)")
        elif abs(deviation) >= cycle_limit:
            reasons.append(f"Cycle time {deviation:+.0f}% vs standard")
        if down_h >= downtime_limit:
            reasons.append(f"Unplanned downtime {down_h:.1f} h in 7 days")
        if risk and risk.level in {"High", "Critical"}:
            reasons.append(f"AG-06 risk {risk.level} ({risk.score:.0f}/100)")
        state = status.state if status else "UNKNOWN"
        if state == "DOWN":
            reasons.append("Currently DOWN")
        if not reasons:
            continue
        machines.append({
            "machine_id": machine.id, "name": machine.name, "line": machine.line, "state": state,
            "utilisation_pct": utilisation, "cycle_deviation_pct": deviation, "unplanned_downtime_h_7d": round(down_h, 1),
            "risk_score": risk.score if risk else None, "risk_level": risk.level if risk else "Not scored",
            "data_completeness_pct": risk.completeness_pct if risk else None, "open_tickets": [t.ticket_no for t in tickets],
            "reasons": reasons, "data_missing": missing, "critical": machine.critical or machine.sole_constraint})
    machines.sort(key=lambda m: (-len(m["reasons"]), -(m["risk_score"] or 0), m["machine_id"]))
    return {"generated_at": iso(now), "source": "AG-06 machine status, cycle events, downtime, risk scores and CMMS tickets",
            "criteria": {"utilisation_floor_pct": utilisation_floor, "cycle_deviation_pct": cycle_limit,
                         "downtime_hours_7d": downtime_limit, "risk_levels": ["High", "Critical"]},
            "machines": machines}


def publish_underperforming(session, hub, run_id):
    """AG-06 publishes the underperforming-machine list at most once per hour for the external Master."""
    report = underperforming(session)
    if not report["machines"]:
        return 0
    event = bus.publish(session, "maintenance.underperforming.reported", "AG-06",
                        dedupe_key=f"underperforming:{utcnow():%Y%m%d%H}", correlation_id=bus.new_correlation_id(),
                        payload={"machines": [{"machine_id": m["machine_id"], "reasons": m["reasons"]} for m in report["machines"]],
                                 "criteria": report["criteria"]},
                        is_simulated=hub.settings.demo)
    if event:
        top = ", ".join(f"{m['machine_id']} ({len(m['reasons'])})" for m in report["machines"][:3])
        bus.log(session, "AG-06", run_id, "underperforming", f"Shared {len(report['machines'])} underperforming machine(s) "
                f"with the external Master; top: {top}")
    return len(report["machines"])


def briefing(session, hub):
    """Read-only plant situation summary for the external Master, assembled from AG-06 / AG-07 records."""
    count = lambda model, *where: session.scalar(select(func.count()).select_from(model).where(*where)) or 0  # noqa: E731
    under = underperforming(session)
    down = [s.machine_id for s in session.scalars(select(MachineStatus).where(MachineStatus.state == "DOWN")).all()]
    affected = set()
    for machine_id in down:
        affected.update(w["work_order_id"] for w in hub.maintenance.impact_report(session, machine_id)["affected_work_orders"])
    agents = [{"id": a.id, "name": a.name, "status": "Paused" if a.paused else a.status,
               "last_run_at": iso(a.last_run_at), "last_error": a.last_error}
              for a in session.scalars(select(Agent).where(Agent.id.in_(INTERNAL_AGENTS)).order_by(Agent.id)).all()]
    return {
        "generated_at": iso(utcnow()),
        "headline": {
            "machines_down": len(down),
            "machines_unknown": count(MachineStatus, MachineStatus.state == "UNKNOWN"),
            "open_p1_abnormalities": count(MachineAbnormality, MachineAbnormality.priority == "P1",
                                           MachineAbnormality.status != "Resolved"),
            "incidents_pending_review": count(CorrelatedIncident, CorrelatedIncident.review_status == "Pending Human Review"),
            "work_orders_affected": len(affected),
            "batches_on_quality_hold": count(QualityHold, QualityHold.active.is_(True)),
            "open_complaints": count(CustomerComplaint, CustomerComplaint.status.notin_(["closed", "Closed", "resolved"])),
            "supplier_reviews_open": count(SupplierQualityFlag, SupplierQualityFlag.status == "Review recommended"),
            "underperforming_machines": len(under["machines"]),
        },
        "underperforming": under["machines"][:5],
        "agents": agents,
        "note": "Read-only situation summary assembled from AG-06 and AG-07 records. Decisions stay with people.",
    }


# =============================================================================== AG-07 -> Procurement
def supplier_statistics(hub):
    service = hub.quality_service
    if service is None:
        return None
    today = datetime.now(getattr(service, "zone", timezone.utc)).date()
    return service.procurement(today)


def flag_suppliers(session, hub, run_id):
    """AG-07: material/supplier quality analysis. Suppliers above the IQC threshold get a review flag for Procurement."""
    data = supplier_statistics(hub)
    if data is None:
        return 0
    threshold = float(setting(session, "AG-07", "supplier_iqc_threshold_pct", SUPPLIER_DEFAULTS["supplier_iqc_threshold_pct"]))
    minimum = int(setting(session, "AG-07", "supplier_min_inspected", SUPPLIER_DEFAULTS["supplier_min_inspected"]))
    flagged = 0
    for row in data.get("supplier_iqc", []):
        pct = row.get("rejection_pct")
        if row["name"] == "Unknown" or pct is None or row["inspected"] < minimum or pct < threshold:
            continue
        key = f"{row['name']}:{data['through']}"
        if session.scalar(select(SupplierQualityFlag.id).where(SupplierQualityFlag.dedupe_key == key)):
            continue
        flag = SupplierQualityFlag(dedupe_key=key, supplier=row["name"], period_from=data["from"], period_to=data["through"],
                                   lots=row["lots"], inspected=row["inspected"], rejected=row["rejected"],
                                   rejection_pct=round(pct, 2), threshold_pct=threshold, is_simulated=bool(data.get("demo")))
        session.add(flag)
        session.flush()
        flagged += 1
        bus.bump(session, "AG-07", "recommendations")
        bus.publish(session, "quality.supplier.flagged", "AG-07", dedupe_key=f"supplier-flag:{key}",
                    correlation_id=bus.new_correlation_id(), payload={
                        "supplier": flag.supplier, "rejection_pct": flag.rejection_pct, "threshold_pct": threshold,
                        "lots": flag.lots, "inspected": flag.inspected, "period": [flag.period_from, flag.period_to]},
                    is_simulated=flag.is_simulated)
        bus.notify(session, ["Procurement"], f"Supplier quality review recommended: {flag.supplier}",
                   f"IQC rejection {flag.rejection_pct:.1f}% over {flag.lots} lot(s) / {flag.inspected} parts "
                   f"({flag.period_from} to {flag.period_to}); review threshold {threshold:.1f}%. This is an inspection "
                   "statistic for buyer review, not a root-cause finding. No supplier or PO has been changed.",
                   source="AG-07", dedupe_key=f"supplier-flag:{key}", severity="warning", ref_type="supplier",
                   ref_id=flag.supplier, is_simulated=flag.is_simulated)
        bus.log(session, "AG-07", run_id, "suppliers", f"{flag.supplier}: IQC rejection {flag.rejection_pct:.1f}% "
                f"(threshold {threshold:.1f}%) - supplier review recommended to Procurement", level="warning")
    return flagged


# =============================================================================== AG-07 -> Sales
def sales_complaint(row):
    """Filtered complaint status for Sales: no defect details, causes, CAPA or supplier names."""
    return {key: (iso(getattr(row, key)) if key == "received_at" else getattr(row, key)) for key in SALES_COMPLAINT_FIELDS}


def share_complaint_status(session, row, run_id, *, created):
    """AG-07 tells Sales the filtered status of a complaint ticket (new ticket or status change)."""
    data = sales_complaint(row)
    event = bus.publish(session, "quality.complaint.status", "AG-07",
                        dedupe_key=f"complaint-status:{row.ticket_id}:{row.status}", correlation_id=bus.new_correlation_id(),
                        batch_id=row.batch_id, product_id=row.product_id, payload=data, is_simulated=row.is_simulated)
    if event and created:
        match = f"batch {row.batch_id}" if row.batch_id else "batch not identified yet (product match needed)" \
            if row.needs_product_match else "batch not identified"
        bus.notify(session, ["Sales"], f"Complaint ticket {row.ticket_id} registered",
                   f"Status: {row.status}; product {row.product_id or 'not identified'}; {match}. Quality is handling the "
                   "complaint. Customer communication stays with Sales - the hub never contacts customers.",
                   source="AG-07", dedupe_key=f"complaint-sales:{row.ticket_id}", severity="info", ref_type="complaint",
                   ref_id=row.ticket_id, is_simulated=row.is_simulated)
    return event is not None


# =============================================================================== AG-07 -> Logistics
def clearance_board(session, hub):
    """Dispatch clearance for every known batch. Only CLEARED is dispatchable; there is no override."""
    rows = hub.quality.clearances(session, hub.quality.all_batches(session))
    order = {"NOT CLEARED": 0, "UNKNOWN": 1, "CLEARED": 2}
    return sorted(rows, key=lambda r: (order.get(r["status"], 3), r["batch_id"]))
