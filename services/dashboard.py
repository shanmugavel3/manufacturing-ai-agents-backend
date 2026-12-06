"""Plant overview, maintenance overview and report aggregations. Every number is computed from stored records."""
from collections import Counter, defaultdict
from datetime import datetime, time, timedelta

from sqlalchemy import func, select

from services.db import iso, utcnow
from agents.maintenance_agent import availability, cycle_stats
from services.models import (
    AgentExecutionLog, CapaRecord, CorrelatedIncident, CustomerComplaint, DowntimeRecord, Inspection, Machine,
    MachineAbnormality, MachineRiskScore, MachineStatus, MaintenanceTicket, RejectionSpike,
)


def shift_of(moment):
    return "A" if 6 <= moment.hour < 14 else "B" if 14 <= moment.hour < 22 else "C"


def window(date_from=None, date_to=None, default_days=7):
    end = datetime.combine(date_to, time.max) if date_to else utcnow()
    start = datetime.combine(date_from, time.min) if date_from else end - timedelta(days=default_days)
    return start, end


def latest_risks(session):
    sub = select(MachineRiskScore.machine_id, func.max(MachineRiskScore.computed_at).label("at")) \
        .group_by(MachineRiskScore.machine_id).subquery()
    rows = session.scalars(select(MachineRiskScore).join(
        sub, (MachineRiskScore.machine_id == sub.c.machine_id) & (MachineRiskScore.computed_at == sub.c.at))).all()
    return {row.machine_id: row for row in rows}


def downtime_seconds(rows, start, end, now):
    total = 0.0
    for row in rows:
        s, e = max(row.started_at, start), min(row.ended_at or now, end)
        if e > s:
            total += (e - s).total_seconds()
    return total


def inspections_query(session, start, end, machine=None, product=None, batch=None, shift=None):
    query = select(Inspection).where(Inspection.inspected_at.between(start, end))
    if machine:
        query = query.where(Inspection.machine_id == machine)
    if product:
        query = query.where(Inspection.product_id == product)
    if batch:
        query = query.where(Inspection.batch_id == batch)
    rows = session.scalars(query.order_by(Inspection.inspected_at)).all()
    if shift:
        rows = [row for row in rows if (row.shift or shift_of(row.inspected_at)) == shift]
    return rows


def plant_overview(hub, session, date_from=None, date_to=None, machine=None, product=None, batch=None, shift=None):
    now = utcnow()
    start, end = window(date_from, date_to)
    machines = session.scalars(select(Machine).order_by(Machine.id)).all()
    if machine:
        machines = [m for m in machines if m.id == machine]
    ids = [m.id for m in machines]
    statuses = {s.machine_id: s for s in session.scalars(select(MachineStatus).where(MachineStatus.machine_id.in_(ids))).all()}
    states = Counter(statuses[m].state if m in statuses else "UNKNOWN" for m in ids)
    utilizations = [s.utilization_pct for s in statuses.values() if s.utilization_pct is not None and s.state != "UNKNOWN"]
    downtime_rows = session.scalars(select(DowntimeRecord).where(
        DowntimeRecord.machine_id.in_(ids), DowntimeRecord.started_at <= end,
        (DowntimeRecord.ended_at.is_(None)) | (DowntimeRecord.ended_at >= start))).all()
    unplanned = [r for r in downtime_rows if not r.planned]
    risks = latest_risks(session)
    risk_levels = Counter(risks[m].level for m in ids if m in risks)
    lots = inspections_query(session, start, end, machine, product, batch, shift)
    inspected = sum(l.inspected for l in lots)
    rejected = sum(l.rejected for l in lots)

    spikes_q = select(RejectionSpike).where(RejectionSpike.status == "Open")
    if machine:
        spikes_q = spikes_q.where(RejectionSpike.machine_id == machine)
    if product:
        spikes_q = spikes_q.where(RejectionSpike.product_id == product)
    if batch:
        spikes_q = spikes_q.where(RejectionSpike.batch_id == batch)
    active_spikes = session.scalars(spikes_q).all()
    open_tickets = session.scalars(select(MaintenanceTicket).where(
        MaintenanceTicket.status.not_in(["Closed", "Rejected"]), MaintenanceTicket.machine_id.in_(ids))).all()
    pending_capa = session.scalar(select(func.count()).select_from(CapaRecord).where(
        CapaRecord.status == "Pending Human Review")) or 0
    complaints = session.scalar(select(func.count()).select_from(CustomerComplaint).where(
        CustomerComplaint.status.in_(["open", "in_progress"]))) or 0
    incidents = session.scalars(select(CorrelatedIncident).order_by(CorrelatedIncident.id.desc())).all()
    batches = hub.quality.all_batches(session)
    if batch:
        batches = [b for b in batches if b == batch]
    clearance = hub.quality.clearances(session, batches)
    blocked = [c for c in clearance if c["status"] != "CLEARED"]

    days = [(start + timedelta(days=i)).date() for i in range((end.date() - start.date()).days + 1)][-14:]
    by_day = defaultdict(lambda: [0, 0])
    defects = Counter()
    for lot in lots:
        by_day[lot.inspected_at.date()][0] += lot.inspected
        by_day[lot.inspected_at.date()][1] += lot.rejected
        defects.update(lot.defect_codes)
    rejection_trend = [{"date": d.isoformat(), "inspected": by_day[d][0], "rejected": by_day[d][1],
                        "rejection_pct": round(100 * by_day[d][1] / by_day[d][0], 2) if by_day[d][0] else None} for d in days]
    downtime_trend, health_trend = [], []
    for d in days:
        s, e = datetime.combine(d, time.min), datetime.combine(d, time.max)
        unplanned_s = downtime_seconds([r for r in unplanned], s, min(e, now), now)
        planned_s = downtime_seconds([r for r in downtime_rows if r.planned], s, min(e, now), now)
        downtime_trend.append({"date": d.isoformat(), "unplanned_h": round(unplanned_s / 3600, 2),
                               "planned_h": round(planned_s / 3600, 2)})
        span = max(1.0, (min(e, now) - s).total_seconds()) * max(1, len(ids))
        health_trend.append({"date": d.isoformat(), "availability_pct": round(100 * (1 - unplanned_s / span), 2)})
    total = sum(defects.values())
    running, pareto = 0, []
    for code, count in defects.most_common(10):
        running += count
        pareto.append({"defect": code, "lots": count, "cumulative_pct": round(100 * running / total, 1)})
    cycles = []
    for m in machines:
        stats = cycle_stats(session, m, now - timedelta(hours=1), now)
        if stats:
            cycles.append({"machine_id": m.id, "standard_s": m.standard_cycle_s, "mean_s": stats["mean_s"],
                           "max_s": stats["max_s"], "deviation_pct": stats["deviation_pct"]})
    correlation = []
    for m in machines:
        machine_lots = [l for l in lots if l.machine_id == m.id]
        if not machine_lots:
            continue
        ins, rej = sum(l.inspected for l in machine_lots), sum(l.rejected for l in machine_lots)
        correlation.append({"machine_id": m.id,
                            "downtime_h": round(downtime_seconds([r for r in unplanned if r.machine_id == m.id], start, end, now) / 3600, 2),
                            "rejection_pct": round(100 * rej / ins, 2) if ins else None,
                            "abnormalities": session.scalar(select(func.count()).select_from(MachineAbnormality).where(
                                MachineAbnormality.machine_id == m.id, MachineAbnormality.detected_at.between(start, end))) or 0})
    activity = session.scalars(select(AgentExecutionLog).order_by(AgentExecutionLog.id.desc()).limit(30)).all()
    return {
        "filters": {"date_from": start.date().isoformat(), "date_to": end.date().isoformat(), "machine": machine,
                    "product": product, "batch": batch, "shift": shift},
        "generated_at": iso(now),
        "kpis": {
            "total_machines": len(ids), "running": states.get("RUN", 0), "idle": states.get("IDLE", 0),
            "down": states.get("DOWN", 0), "unknown": states.get("UNKNOWN", 0),
            "utilization_pct": round(sum(utilizations) / len(utilizations), 1) if utilizations else None,
            "downtime_hours": round(downtime_seconds(unplanned, start, end, now) / 3600, 2),
            "high_risk_machines": risk_levels.get("High", 0) + risk_levels.get("Critical", 0),
            "inspected": inspected, "rejected": rejected,
            "rejection_pct": round(100 * rejected / inspected, 2) if inspected else None,
            "active_spikes": len(active_spikes), "open_tickets": len(open_tickets), "pending_capa": pending_capa,
            "open_complaints": complaints, "blocked_batches": len(blocked),
            "incidents": len(incidents), "incidents_pending_review": sum(i.review_status == "Pending Human Review" for i in incidents),
        },
        "charts": {
            "machine_status": [{"state": s, "count": states.get(s, 0)} for s in ("RUN", "IDLE", "DOWN", "UNKNOWN")],
            "health_trend": health_trend, "downtime_trend": downtime_trend, "rejection_trend": rejection_trend,
            "defect_pareto": pareto, "cycle_variation": cycles,
            "risk_distribution": [{"level": l, "count": risk_levels.get(l, 0)} for l in ("Low", "Medium", "High", "Critical")],
            "quality_maintenance": correlation,
        },
        "blocked_batches": blocked[:50],
        "activity": [{"id": a.id, "agent_id": a.agent_id, "step": a.step, "message": a.message, "level": a.level,
                      "at": iso(a.created_at), "correlation_id": a.correlation_id} for a in activity],
        "options": {
            "machines": [m.id for m in session.scalars(select(Machine).order_by(Machine.id)).all()],
            "products": sorted({p for p, in session.execute(select(Inspection.product_id).distinct())}),
            "shifts": ["A", "B", "C"],
        },
    }


def maintenance_overview(hub, session):
    now = utcnow()
    machines = session.scalars(select(Machine).order_by(Machine.id)).all()
    statuses = {s.machine_id: s for s in session.scalars(select(MachineStatus)).all()}
    risks = latest_risks(session)
    open_abn = session.scalars(select(MachineAbnormality).where(MachineAbnormality.status == "Open")
                               .order_by(MachineAbnormality.detected_at.desc())).all()
    tickets = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.status.not_in(["Closed", "Rejected"]))).all()
    week = session.scalars(select(DowntimeRecord).where(DowntimeRecord.started_at >= now - timedelta(days=7))).all()
    return {
        "machines": [{"machine_id": m.id, "name": m.name, "state": statuses[m.id].state if m.id in statuses else "UNKNOWN",
                      "risk": risks[m.id].level if m.id in risks else None,
                      "risk_score": risks[m.id].score if m.id in risks else None,
                      "available": availability(session, m.id)["available"]} for m in machines],
        "open_abnormalities": len(open_abn), "p1_open": sum(a.priority == "P1" for a in open_abn),
        "open_tickets": len(tickets), "awaiting_review": sum(t.status in ("Draft", "Pending Review") for t in tickets),
        "downtime_7d_h": round(downtime_seconds([r for r in week if not r.planned], now - timedelta(days=7), now, now) / 3600, 2),
        "latest_abnormalities": [{"id": a.id, "machine_id": a.machine_id, "type": a.abnormality_type, "priority": a.priority,
                                  "summary": a.summary, "detected_at": iso(a.detected_at)} for a in open_abn[:8]],
    }
