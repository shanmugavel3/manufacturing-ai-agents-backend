"""REST + WebSocket API for the Manufacturing AI Intelligence Hub (mounted at /api/hub)."""
import asyncio
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta
import secrets
from typing import Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, inspect as sa_inspect, select

from services import bus, integrations
from config import load_settings
from services.dashboard import latest_risks, maintenance_overview, plant_overview, window
from services.db import iso, parse_time, utcnow
from services.llm import LLMUnavailable, ReportOutput
from agents.maintenance_agent import availability, cycle_stats, machine_evidence, open_tickets, source_label
from services.models import (
    EmailOutbox,
    Agent, AgentConfiguration, AgentEvent, AgentExecutionLog, AuditLog, AutomationJob, BreakdownHistory, CapaRecord,
    CorrelatedIncident, CustomerComplaint, DowntimeRecord, IncidentEvidence, Inspection, Machine, MachineAbnormality,
    MachineEvent, MachineRiskScore, MachineStatus, MaintenanceTicket, Notification, PreventiveMaintenance,
    QualityHold, QualityInvestigation, RejectionSpike, Role, SensorReading, User, WorkOrder,
    SupplierQualityFlag,
)
from services.runtime import Hub
from services.security import (
    ANONYMOUS_VIEWER, DEMO_USERS, FORBIDDEN_ACTIONS, PERMISSIONS, ROLE_INBOX, ROLES, audit, demo_token, resolve,
    token_hash,
)
from services.workers import control_agent

router = APIRouter(prefix="/api/hub", tags=["Manufacturing AI Hub"])


# ---------------------------------------------------------------------------- helpers
def to_dict(obj, exclude=()):
    data = {}
    for column in sa_inspect(obj).mapper.column_attrs:
        if column.key in exclude:
            continue
        value = getattr(obj, column.key)
        data[column.key] = iso(value) if isinstance(value, datetime) else value
    return data


def hub_of(request: Request) -> Hub:
    return request.app.state.hub


def bearer(request: Request):
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    return token.strip() if scheme.lower() == "bearer" else ""


def principal(request: Request):
    hub = hub_of(request)
    token = bearer(request)
    with hub.db.session(readonly=True) as session:
        user = resolve(session, token)
    if user:
        return user
    if token:
        raise HTTPException(401, "Invalid or inactive hub token")
    if hub.settings.demo:
        return ANONYMOUS_VIEWER
    raise HTTPException(401, "A hub token is required")


def need(permission):
    def check(request: Request, user=Depends(principal)):
        if not user.can(permission):
            with hub_of(request).db.session() as session:
                audit(session, user.username, f"denied:{permission}", request.url.path, allowed=False, role=user.role)
            raise HTTPException(403, f"Your role ({user.role}) lacks permission '{permission}'")
        return user
    return check


def refuse(request, user, action, target):
    with hub_of(request).db.session() as session:
        audit(session, user.username, action, target, allowed=False, role=user.role, reason=FORBIDDEN_ACTIONS[action])
    raise HTTPException(403, FORBIDDEN_ACTIONS[action])


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["approve", "reject", "confirm"]
    note: str | None = Field(default=None, max_length=2000)


class Note(BaseModel):
    model_config = ConfigDict(extra="forbid")
    note: str = Field(min_length=1, max_length=2000)


# ---------------------------------------------------------------------------- meta / auth
@router.get("/meta")
def meta(request: Request):
    hub = hub_of(request)
    return {"mode": hub.settings.mode, "demo": hub.settings.demo, "llm_engine": hub.llm.name,
            "llm_provider": hub.settings.llm_provider, "worker_mode": hub.settings.worker_mode,
            "poll_seconds": hub.settings.poll_seconds, "simulator_seconds": hub.settings.simulator_seconds,
            "ag07_available": hub.quality_service is not None}


@router.get("/me")
def me(user=Depends(principal)):
    return {"username": user.username, "full_name": user.full_name, "role": user.role,
            "role_name": ROLES.get(user.role, (user.role,))[0], "permissions": sorted(user.permissions),
            "inbox": ROLE_INBOX.get(user.role)}


@router.get("/demo-users")
def demo_users(request: Request):
    if not hub_of(request).settings.demo:
        raise HTTPException(404, "Demo users exist only in demo mode")
    return [{"username": u, "full_name": n, "role": r, "role_name": ROLES[r][0], "token": demo_token(u)}
            for u, n, r in DEMO_USERS]


# ---------------------------------------------------------------------------- overview / agents
@router.get("/overview")
def overview(request: Request, date_from: date | None = None, date_to: date | None = None, machine: str | None = None,
             product: str | None = None, batch: str | None = None, shift: str | None = None, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        return plant_overview(hub, session, date_from, date_to, machine, product, batch, shift)


def agent_view(hub, session, agent):
    now = utcnow()
    counters = agent.counters or {}
    online = bool(agent.lease_until and agent.lease_until >= now - timedelta(seconds=5))
    status = "Paused" if agent.paused else agent.status if online else "Offline (no worker)"
    events = session.scalars(select(AgentEvent).where(
        (AgentEvent.source_agent == agent.id) | (AgentEvent.target_agent == agent.id),
        AgentEvent.target_agent.is_not(None)).order_by(AgentEvent.id.desc()).limit(12)).all()
    sources = {
        "AG-06": [("MES (machine states, cycles, stops)", MachineEvent.occurred_at), ("MQTT IoT sensors", SensorReading.observed_at),
                  ("CMMS (tickets, breakdown history)", BreakdownHistory.started_at)],
        "AG-07": [("QMS inspections (via AG-07 store)", Inspection.inspected_at), ("Complaints (mail/portal)", CustomerComplaint.received_at),
                  ("QMS holds / clearance", QualityHold.observed_at), ("Supplier IQC review flags", SupplierQualityFlag.created_at)],
    }.get(agent.id, [])
    simulated = hub.settings.demo
    return {
        "id": agent.id, "name": agent.name, "department": agent.department, "status": status, "online": online,
        "paused": agent.paused, "current_task": agent.current_task, "last_run_at": iso(agent.last_run_at),
        "next_run_at": None if agent.paused else iso(agent.next_run_at), "last_error": agent.last_error,
        "records_processed": counters.get("records_processed", 0),
        "abnormalities_detected": counters.get("abnormalities_detected", 0),
        "recommendations": counters.get("recommendations", 0) + counters.get("tickets_drafted", 0),
        "failed_tasks": counters.get("failed_tasks", 0), "notifications_sent": counters.get("notifications_sent", 0),
        "cycles": counters.get("cycles", 0), "counters": counters, "tools": agent.tools, "permissions": agent.permissions,
        "system_prompt": agent.system_prompt,
        "llm_engine": getattr(hub.agents.get(agent.id), "engine", None) or hub.llm.name,
        "data_sources": [{"name": name, "status": "Simulated" if simulated else "Live",
                          "last_record_at": iso(session.scalar(select(func.max(column))))} for name, column in sources],
        "communication": [bus.event_dict(e) for e in events],
    }


@router.get("/agents")
def agents(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        rows = session.scalars(select(Agent).where(Agent.id.in_(list(hub.agents))).order_by(Agent.id)).all()
        return [agent_view(hub, session, a) for a in rows]


@router.post("/agents/{agent_id}/{action}", status_code=202)
def agent_control(agent_id: str, action: str, request: Request, user=Depends(principal)):
    hub = hub_of(request)
    if agent_id not in hub.agents or action not in {"start", "pause", "resume", "run-now"}:
        raise HTTPException(404, "Unknown agent or action")
    need(f"agent.control.{agent_id}")(request, user)
    control_agent(hub, agent_id, action)
    if agent_id == "AG-07" and action == "run-now" and getattr(request.app.state, "wake", None):
        request.app.state.force_run = True
        request.app.state.wake()
    with hub.db.session() as session:
        audit(session, user.username, f"agent.{action}", agent_id, role=user.role)
        return agent_view(hub, session, session.get(Agent, agent_id))


@router.get("/activity")
def activity(request: Request, agent: str | None = None, correlation_id: str | None = None,
             after_id: int = 0, limit: int = Query(100, le=500), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(AgentExecutionLog).where(AgentExecutionLog.id > after_id)
        if agent:
            query = query.where(AgentExecutionLog.agent_id == agent)
        if correlation_id:
            query = query.where(AgentExecutionLog.correlation_id == correlation_id)
        rows = session.scalars(query.order_by(AgentExecutionLog.id.desc()).limit(limit)).all()
        return [to_dict(r) for r in rows]


@router.get("/events")
def events(request: Request, type: str | None = None, agent: str | None = None, status: str | None = None,
           correlation_id: str | None = None, limit: int = Query(100, le=500), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(AgentEvent)
        if type:
            query = query.where(AgentEvent.event_type == type)
        if agent:
            query = query.where((AgentEvent.source_agent == agent) | (AgentEvent.target_agent == agent))
        if status:
            query = query.where(AgentEvent.status == status)
        if correlation_id:
            query = query.where(AgentEvent.correlation_id == correlation_id)
        return [bus.event_dict(e) for e in session.scalars(query.order_by(AgentEvent.id.desc()).limit(limit)).all()]


# ---------------------------------------------------------------------------- incidents
def incident_view(session, incident, detail=False):
    data = to_dict(incident)
    ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.incident_id == incident.id)).first()
    capa = session.scalars(select(CapaRecord).where(CapaRecord.incident_id == incident.id)).first()
    data["linked_ticket"] = {"ticket_no": ticket.ticket_no, "status": ticket.status, "priority": ticket.priority} if ticket else None
    data["linked_capa"] = {"capa_id": capa.capa_id, "status": capa.status} if capa else None
    if detail:
        data["evidence"] = [to_dict(e) for e in session.scalars(select(IncidentEvidence).where(
            IncidentEvidence.incident_id == incident.id).order_by(IncidentEvidence.observed_at)).all()]
        data["timeline"] = [to_dict(l) for l in session.scalars(select(AgentExecutionLog).where(
            AgentExecutionLog.correlation_id == incident.correlation_id).order_by(AgentExecutionLog.id)).all()]
        data["events"] = [bus.event_dict(e) for e in session.scalars(select(AgentEvent).where(
            AgentEvent.correlation_id == incident.correlation_id).order_by(AgentEvent.id)).all()]
        abn = session.get(MachineAbnormality, incident.abnormality_id) if incident.abnormality_id else None
        if abn:
            data["timeline"] += [to_dict(l) for l in session.scalars(select(AgentExecutionLog).where(
                AgentExecutionLog.correlation_id == abn.correlation_id).order_by(AgentExecutionLog.id)).all()]
            data["events"] += [bus.event_dict(e) for e in session.scalars(select(AgentEvent).where(
                AgentEvent.correlation_id == abn.correlation_id).order_by(AgentEvent.id)).all()]
        data["timeline"].sort(key=lambda item: item["id"])
        data["events"].sort(key=lambda item: item["id"])
    return data


@router.get("/incidents")
def incidents(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [incident_view(session, i) for i in session.scalars(select(CorrelatedIncident).order_by(CorrelatedIncident.id.desc())).all()]


@router.get("/incidents/{incident_no}")
def incident(incident_no: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.scalars(select(CorrelatedIncident).where(CorrelatedIncident.incident_no == incident_no)).first()
        if not row:
            raise HTTPException(404, "Incident not found")
        return incident_view(session, row, detail=True)


@router.post("/incidents/{incident_no}/review")
def review_incident(incident_no: str, body: Decision, request: Request, user=Depends(need("incident.review"))):
    with hub_of(request).db.session() as session:
        row = session.scalars(select(CorrelatedIncident).where(CorrelatedIncident.incident_no == incident_no)).first()
        if not row:
            raise HTTPException(404, "Incident not found")
        if body.decision not in {"confirm", "reject"}:
            raise HTTPException(422, "Use confirm or reject")
        row.review_status = "Correlation Confirmed" if body.decision == "confirm" else "Correlation Rejected"
        row.reviewed_by, row.reviewed_at, row.review_note = user.username, utcnow(), body.note
        audit(session, user.username, f"incident.{body.decision}", incident_no, role=user.role, note=body.note)
        bus.log(session, "AG-07", "human-review", "review", f"{user.full_name or user.username} marked {incident_no}: "
                f"{row.review_status}", correlation_id=row.correlation_id)
        return incident_view(session, row, detail=True)


# ---------------------------------------------------------------------------- quality
@router.get("/quality/summary")
def quality_summary(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        start = utcnow() - timedelta(days=7)
        lots = session.scalars(select(Inspection).where(Inspection.inspected_at >= start)).all()
        ins, rej = sum(l.inspected for l in lots), sum(l.rejected for l in lots)
        return {"inspections_7d": len(lots), "inspected_7d": ins, "rejected_7d": rej,
                "rejection_pct_7d": round(100 * rej / ins, 2) if ins else None,
                "open_spikes": session.scalar(select(func.count()).select_from(RejectionSpike).where(RejectionSpike.status == "Open")),
                "pending_capa": session.scalar(select(func.count()).select_from(CapaRecord).where(CapaRecord.status == "Pending Human Review")),
                "active_holds": session.scalar(select(func.count()).select_from(QualityHold).where(QualityHold.active.is_(True))),
                "open_complaints": session.scalar(select(func.count()).select_from(CustomerComplaint).where(
                    CustomerComplaint.status.in_(["open", "in_progress"])))}


def spike_view(session, spike, detail=False):
    data = to_dict(spike)
    capa = session.scalars(select(CapaRecord).where(CapaRecord.spike_id == spike.id)).first()
    inv = session.scalars(select(QualityInvestigation).where(QualityInvestigation.spike_id == spike.id)).first()
    inc = session.scalars(select(CorrelatedIncident).where(CorrelatedIncident.spike_id == spike.id)).first()
    data.update(capa_id=capa.capa_id if capa else None, capa_status=capa.status if capa else None,
                investigation_status=inv.status if inv else None, incident_no=inc.incident_no if inc else None)
    if detail:
        data["investigation"] = to_dict(inv) if inv else None
        data["capa"] = to_dict(capa) if capa else None
    return data


@router.get("/quality/spikes")
def spikes(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [spike_view(session, s) for s in session.scalars(select(RejectionSpike).order_by(RejectionSpike.id.desc())).all()]


@router.get("/quality/spikes/{spike_key}")
def spike(spike_key: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.scalars(select(RejectionSpike).where(RejectionSpike.spike_key == spike_key)).first()
        if not row:
            raise HTTPException(404, "Spike not found")
        return spike_view(session, row, detail=True)


@router.get("/quality/capa")
def capas(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(c) for c in session.scalars(select(CapaRecord).order_by(CapaRecord.id.desc())).all()]


@router.get("/quality/capa/{capa_id}")
def capa(capa_id: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.scalars(select(CapaRecord).where(CapaRecord.capa_id == capa_id)).first()
        if not row:
            raise HTTPException(404, "CAPA not found")
        data = to_dict(row)
        if row.spike_id:
            data["spike"] = spike_view(session, session.get(RejectionSpike, row.spike_id), detail=False)
        return data


@router.post("/quality/capa/{capa_id}/review")
def review_capa(capa_id: str, body: Decision, request: Request, user=Depends(need("capa.review"))):
    with hub_of(request).db.session() as session:
        row = session.scalars(select(CapaRecord).where(CapaRecord.capa_id == capa_id)).first()
        if not row:
            raise HTTPException(404, "CAPA not found")
        if row.status != "Pending Human Review":
            raise HTTPException(409, f"CAPA is already {row.status}")
        if body.decision not in {"approve", "reject"}:
            raise HTTPException(422, "Use approve or reject")
        row.status = "Approved - create/link official record in QMS" if body.decision == "approve" else "Rejected"
        row.reviewed_by, row.reviewed_at, row.review_note = user.username, utcnow(), body.note
        audit(session, user.username, f"capa.{body.decision}", capa_id, role=user.role, note=body.note)
        bus.log(session, "AG-07", "human-review", "review", f"{user.full_name or user.username} {body.decision}d CAPA {capa_id}")
        return to_dict(row)


class CapaEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    containment: list[str] | None = None
    corrective_actions: list[str] | None = None
    preventive_actions: list[str] | None = None
    verification_plan: str | None = Field(default=None, max_length=1000)
    department: str | None = Field(default=None, max_length=120)


@router.post("/quality/capa/{capa_id}/edit")
def edit_capa(capa_id: str, body: CapaEdit, request: Request, user=Depends(need("capa.edit"))):
    with hub_of(request).db.session() as session:
        row = session.scalars(select(CapaRecord).where(CapaRecord.capa_id == capa_id)).first()
        if not row:
            raise HTTPException(404, "CAPA not found")
        if row.status != "Pending Human Review":
            raise HTTPException(409, "Only drafts pending review can be edited")
        for key, value in body.model_dump(exclude_none=True).items():
            setattr(row, key, value)
        audit(session, user.username, "capa.edit", capa_id, role=user.role, fields=list(body.model_dump(exclude_none=True)))
        return to_dict(row)


@router.get("/quality/complaints")
def complaints(request: Request, user=Depends(need("view.complaints"))):
    with hub_of(request).db.session(readonly=True) as session:
        rows = session.scalars(select(CustomerComplaint).order_by(CustomerComplaint.received_at.desc())).all()
        if not user.can("view"):  # Sales: filtered status view only
            return [{"ticket_id": r.ticket_id, "product_id": r.product_id, "batch_id": r.batch_id, "status": r.status,
                     "received_at": iso(r.received_at), "channel": r.channel, "under_investigation": bool(r.linked_spike_id)}
                    for r in rows]
        return [to_dict(r) for r in rows]


@router.get("/quality/clearance")
def clearance(request: Request, batch: str | None = Query(None, min_length=1, max_length=120), user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        if batch:
            return hub.quality.clearance(session, batch)
        return hub.quality.clearances(session, hub.quality.all_batches(session))


@router.get("/quality/holds")
def holds(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(h) for h in session.scalars(select(QualityHold).order_by(QualityHold.observed_at.desc())).all()]


@router.post("/quality/holds/{batch}/release")
def release_hold(batch: str, request: Request, user=Depends(principal)):
    refuse(request, user, "hold.release", batch)


# ---------------------------------------------------------------------------- maintenance
@router.get("/maintenance/overview")
def maint_overview(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        return maintenance_overview(hub, session)


def machine_view(session, machine, risks):
    status = session.get(MachineStatus, machine.id)
    sensors = {}
    for tag in machine.sensors:
        reading = session.scalars(select(SensorReading).where(SensorReading.machine_id == machine.id, SensorReading.tag == tag)
                                  .order_by(SensorReading.observed_at.desc()).limit(1)).first()
        limit = machine.thresholds.get(tag, {})
        sensors[tag] = None if reading is None else {
            "value": reading.value, "unit": reading.unit, "at": iso(reading.observed_at), "limits": limit,
            "source": source_label(reading.source, reading.is_simulated),
            "out_of_limit": bool(("max" in limit and reading.value > limit["max"]) or ("min" in limit and reading.value < limit["min"])),
            "stale": status is not None and status.state == "UNKNOWN"}
    downtime_today = session.scalars(select(DowntimeRecord).where(
        DowntimeRecord.machine_id == machine.id, DowntimeRecord.started_at >= utcnow().replace(hour=0, minute=0, second=0))).all()
    risk = risks.get(machine.id)
    return {**to_dict(machine), "state": status.state if status else "UNKNOWN",
            "reported_state": status.reported_state if status else None,
            "state_since": iso(status.state_since) if status else None,
            "last_heartbeat": iso(status.last_heartbeat) if status else None,
            "cycle_time_s": status.cycle_time_s if status and status.state != "UNKNOWN" else None,
            "utilization_pct": status.utilization_pct if status and status.state != "UNKNOWN" else None,
            "operating_hours": status.operating_hours if status else None,
            "current_batch_id": status.current_batch_id if status else None,
            "sensor_values": sensors,
            "sensors_not_installed": sorted({"temperature", "vibration", "current", "pressure"} - set(machine.sensors)),
            "downtime_today_min": round(sum(((d.ended_at or utcnow()) - d.started_at).total_seconds() for d in downtime_today) / 60, 1),
            "risk_level": risk.level if risk else None, "risk_score": risk.score if risk else None,
            "state_source": source_label(status.source, status.is_simulated) if status else None,
            "last_updated": iso(max((t for t in (status.updated_at, status.last_heartbeat) if t), default=None)) if status else None,
            "availability": availability(session, machine.id)}


@router.get("/maintenance/machines")
def machines(request: Request, include_inactive: bool = False, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        risks = latest_risks(session)
        query = select(Machine).order_by(Machine.id)
        if not include_inactive:
            query = query.where(Machine.active.is_(True))
        return [machine_view(session, m, risks) for m in session.scalars(query).all()]


@router.get("/maintenance/machines/{machine_id}")
def machine_detail(machine_id: str, request: Request, hours: int = Query(2, ge=1, le=72), user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        start = utcnow() - timedelta(hours=hours)
        series = {}
        for tag in machine.sensors:
            series[tag] = [{"at": iso(r.observed_at), "value": r.value} for r in session.scalars(
                select(SensorReading).where(SensorReading.machine_id == machine_id, SensorReading.tag == tag,
                                            SensorReading.observed_at >= start).order_by(SensorReading.observed_at)).all()]
        cycles = [{"at": iso(e.occurred_at), "cycle_time_s": e.cycle_time_s} for e in session.scalars(
            select(MachineEvent).where(MachineEvent.machine_id == machine_id, MachineEvent.event_type == "CYCLE",
                                       MachineEvent.occurred_at >= start).order_by(MachineEvent.occurred_at)).all()]
        return {"machine": machine_view(session, machine, latest_risks(session)),
                "sensor_series": series, "cycle_series": cycles,
                "evidence": machine_evidence(session, machine_id, start, utcnow()),
                "impact": hub.maintenance.impact_report(session, machine_id),
                "risk_history": [to_dict(r) for r in session.scalars(select(MachineRiskScore).where(
                    MachineRiskScore.machine_id == machine_id).order_by(MachineRiskScore.computed_at.desc()).limit(20)).all()]}


@router.post("/maintenance/machines/{machine_id}/return-to-service")
def return_to_service(machine_id: str, request: Request, user=Depends(need("machine.availability"))):
    with hub_of(request).db.session() as session:
        if not session.get(Machine, machine_id):
            raise HTTPException(404, "Machine not found")
        state = availability(session, machine_id)
        if state["blocking_tickets"]:
            audit(session, user.username, "machine.return_to_service", machine_id, allowed=False, role=user.role,
                  reason=state["reason"])
            raise HTTPException(409, f"Cannot mark {machine_id} available: {state['reason']}")
        audit(session, user.username, "machine.return_to_service", machine_id, role=user.role)
        return {**state, "note": "Recorded. Physical machine state still comes only from MES/IoT (read-only)."}


@router.post("/maintenance/machines/{machine_id}/start")
def machine_start(machine_id: str, request: Request, user=Depends(principal)):
    refuse(request, user, "machine.start", machine_id)


@router.post("/maintenance/machines/{machine_id}/stop")
def machine_stop(machine_id: str, request: Request, user=Depends(principal)):
    refuse(request, user, "machine.stop", machine_id)


@router.post("/maintenance/machines/{machine_id}/plc-write")
def plc_write(machine_id: str, request: Request, user=Depends(principal)):
    refuse(request, user, "plc.write", machine_id)


@router.get("/maintenance/abnormalities")
def abnormalities(request: Request, status: str | None = None, machine: str | None = None,
                  limit: int = Query(200, le=1000), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(MachineAbnormality)
        if status:
            query = query.where(MachineAbnormality.status == status)
        if machine:
            query = query.where(MachineAbnormality.machine_id == machine)
        return [to_dict(a) for a in session.scalars(query.order_by(MachineAbnormality.detected_at.desc()).limit(limit)).all()]


@router.get("/maintenance/risk")
def risk(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        risks = latest_risks(session)
        machines = {m.id: m for m in session.scalars(select(Machine)).all()}
        return sorted([{**to_dict(r), "machine_name": machines[r.machine_id].name, "process": machines[r.machine_id].process}
                       for r in risks.values()], key=lambda item: -item["score"])


@router.get("/maintenance/tickets")
def tickets(request: Request, status: str | None = None, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(MaintenanceTicket)
        if status == "open":
            query = query.where(MaintenanceTicket.status.not_in(["Closed", "Rejected"]))
        return [to_dict(t) for t in session.scalars(query.order_by(MaintenanceTicket.id.desc())).all()]


def get_ticket(session, ticket_no):
    row = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.ticket_no == ticket_no)).first()
    if not row:
        raise HTTPException(404, "Ticket not found")
    return row


@router.get("/maintenance/tickets/{ticket_no}")
def ticket(ticket_no: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = get_ticket(session, ticket_no)
        data = to_dict(row)
        data["impact"] = hub_of(request).maintenance.impact_report(session, row.machine_id)
        return data


@router.post("/maintenance/tickets/{ticket_no}/review")
def review_ticket(ticket_no: str, body: Decision, request: Request, user=Depends(need("ticket.review"))):
    with hub_of(request).db.session() as session:
        row = get_ticket(session, ticket_no)
        if row.status not in ("Draft", "Pending Review"):
            raise HTTPException(409, f"Ticket is already {row.status}")
        if body.decision not in {"approve", "reject"}:
            raise HTTPException(422, "Use approve or reject")
        row.status = "Approved" if body.decision == "approve" else "Rejected"
        row.approved_by = user.username
        if body.decision == "approve" and hub_of(request).settings.demo:
            row.cmms_ref, row.cmms_status = row.cmms_ref or f"CMMS-{row.id:05d}", "Open"
            row.estimated_repair_minutes = row.estimated_repair_minutes or 90.0   # provided by (simulated) CMMS
        row.repair_progress = row.repair_progress + [{"at": iso(utcnow()), "by": user.username,
                                                      "note": f"Supervisor {body.decision}d draft. {body.note or ''}".strip()}]
        audit(session, user.username, f"ticket.{body.decision}", ticket_no, role=user.role, note=body.note)
        bus.log(session, "AG-06", "human-review", "review", f"{user.full_name or user.username} {body.decision}d ticket {ticket_no}")
        return to_dict(row)


@router.post("/maintenance/tickets/{ticket_no}/progress")
def ticket_progress(ticket_no: str, body: Note, request: Request, user=Depends(need("ticket.progress"))):
    with hub_of(request).db.session() as session:
        row = get_ticket(session, ticket_no)
        if row.status in {"Closed", "Rejected", "Draft", "Pending Review"}:
            raise HTTPException(409, "Progress can be recorded only on approved, open tickets")
        if row.status == "Approved":
            row.status = "In Progress"
        row.repair_progress = row.repair_progress + [{"at": iso(utcnow()), "by": user.username, "note": body.note}]
        audit(session, user.username, "ticket.progress", ticket_no, role=user.role)
        return to_dict(row)


@router.post("/maintenance/tickets/{ticket_no}/close")
def close_ticket(ticket_no: str, body: Note, request: Request, user=Depends(need("ticket.close"))):
    with hub_of(request).db.session() as session:
        row = get_ticket(session, ticket_no)
        if row.status in {"Closed", "Rejected", "Draft", "Pending Review"}:
            raise HTTPException(409, "Only approved, open tickets can be closed")
        row.status, row.closed_by, row.closed_at = "Closed", user.username, utcnow()
        row.repair_progress = row.repair_progress + [{"at": iso(utcnow()), "by": user.username, "note": f"Closed: {body.note}"}]
        for abn in session.scalars(select(MachineAbnormality).where(
                MachineAbnormality.id.in_(row.evidence.get("related_abnormalities", [row.abnormality_id])))).all():
            abn.status = "Resolved"
        correlation = bus.new_correlation_id()
        bus.publish(session, "maintenance.ticket.closed", "AG-06", target="AG-07", dedupe_key=f"ticket-closed:{ticket_no}",
                    correlation_id=correlation, machine_id=row.machine_id,
                    payload={"ticket_no": ticket_no, "closed_by": user.username, "incident_id": row.incident_id})
        audit(session, user.username, "ticket.close", ticket_no, role=user.role, note=body.note)
        bus.wake_after_commit(session)
        return to_dict(row)


@router.post("/maintenance/tickets/{ticket_no}/assign")
def assign_ticket(ticket_no: str, request: Request, user=Depends(principal)):
    refuse(request, user, "technician.assign", ticket_no)


@router.get("/maintenance/pm")
def pm(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(p) for p in session.scalars(select(PreventiveMaintenance).order_by(PreventiveMaintenance.id.desc())).all()]


@router.post("/maintenance/pm/{pm_id}/review")
def review_pm(pm_id: int, body: Decision, request: Request, user=Depends(need("pm.review"))):
    with hub_of(request).db.session() as session:
        row = session.get(PreventiveMaintenance, pm_id)
        if not row:
            raise HTTPException(404, "Recommendation not found")
        if row.status != "Pending Approval":
            raise HTTPException(409, f"Recommendation already {row.status}")
        row.status = "Approved" if body.decision == "approve" else "Rejected"
        row.decided_by, row.decided_at = user.username, utcnow()
        audit(session, user.username, f"pm.{body.decision}", str(pm_id), role=user.role)
        return to_dict(row)


@router.get("/maintenance/downtime")
def downtime(request: Request, days: int = Query(14, ge=1, le=90), machine: str | None = None, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        start = utcnow() - timedelta(days=days)
        query = select(DowntimeRecord).where(DowntimeRecord.started_at >= start)
        if machine:
            query = query.where(DowntimeRecord.machine_id == machine)
        rows = session.scalars(query.order_by(DowntimeRecord.started_at.desc())).all()
        now = utcnow()
        by_machine, by_reason = {}, {}
        for r in rows:
            minutes = ((r.ended_at or now) - r.started_at).total_seconds() / 60
            key = "planned" if r.planned else "unplanned"
            by_machine.setdefault(r.machine_id, {"machine_id": r.machine_id, "planned": 0, "unplanned": 0, "events": 0})
            by_machine[r.machine_id][key] += round(minutes, 1)
            by_machine[r.machine_id]["events"] += 1
            by_reason[r.reason] = round(by_reason.get(r.reason, 0) + minutes, 1)
        return {"records": [to_dict(r) for r in rows[:300]],
                "by_machine": sorted(by_machine.values(), key=lambda item: -item["unplanned"]),
                "by_reason": [{"reason": k, "minutes": v} for k, v in sorted(by_reason.items(), key=lambda kv: -kv[1])]}


@router.get("/maintenance/recurring")
def recurring(request: Request, days: int = Query(90, ge=7, le=365), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        rows = session.scalars(select(BreakdownHistory).where(BreakdownHistory.started_at >= utcnow() - timedelta(days=days))
                               .order_by(BreakdownHistory.started_at.desc())).all()
        stops = session.execute(select(MachineEvent.machine_id, MachineEvent.failure_code, func.count()).where(
            MachineEvent.failure_code.is_not(None), MachineEvent.occurred_at >= utcnow() - timedelta(days=days))
            .group_by(MachineEvent.machine_id, MachineEvent.failure_code)).all()
        groups = {}
        for r in rows:
            g = groups.setdefault((r.machine_id, r.failure_code), {"machine_id": r.machine_id, "failure_code": r.failure_code,
                                                                   "breakdowns": 0, "stop_events": 0, "last_at": None, "records": []})
            g["breakdowns"] += 1
            g["last_at"] = max(g["last_at"] or iso(r.started_at), iso(r.started_at))
            g["records"].append(to_dict(r))
        for machine_id, code, count in stops:
            g = groups.setdefault((machine_id, code), {"machine_id": machine_id, "failure_code": code, "breakdowns": 0,
                                                       "stop_events": 0, "last_at": None, "records": []})
            g["stop_events"] += count
        result = sorted(groups.values(), key=lambda g: -(g["breakdowns"] * 10 + g["stop_events"]))
        for g in result:
            g["recurring"] = g["breakdowns"] >= 2 or g["stop_events"] >= 3
        return result


@router.get("/maintenance/impact")
def impacts(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        affected = {s.machine_id for s in session.scalars(select(MachineStatus).where(MachineStatus.state.in_(["DOWN", "UNKNOWN"]))).all()}
        affected |= {t.machine_id for t in session.scalars(select(MaintenanceTicket).where(
            MaintenanceTicket.status.not_in(["Closed", "Rejected"]), MaintenanceTicket.blocking.is_(True))).all()}
        return [hub.maintenance.impact_report(session, m) for m in sorted(affected)]


@router.get("/maintenance/reports/health")
def health_report(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        risks = latest_risks(session)
        out = []
        for m in session.scalars(select(Machine).order_by(Machine.id)).all():
            view = machine_view(session, m, risks)
            r = risks.get(m.id)
            week = session.scalars(select(DowntimeRecord).where(DowntimeRecord.machine_id == m.id, DowntimeRecord.planned.is_(False),
                                                                DowntimeRecord.started_at >= utcnow() - timedelta(days=7))).all()
            gaps = []
            if view["sensors_not_installed"]:
                gaps.append(f"Not installed: {', '.join(view['sensors_not_installed'])}")
            if view["state"] == "UNKNOWN":
                gaps.append("No current heartbeat - live values withheld")
            if r and r.missing_data:
                gaps.extend(r.missing_data)
            out.append({"machine_id": m.id, "name": m.name, "state": view["state"], "availability": view["availability"],
                        "risk_level": view["risk_level"], "risk_score": view["risk_score"],
                        "risk_explanation": r.explanation if r else None, "factors": r.factors if r else [],
                        "data_completeness_pct": r.completeness_pct if r else None,
                        "open_tickets": [t.ticket_no for t in open_tickets(session, m.id)],
                        "unplanned_downtime_7d_h": round(sum(((d.ended_at or utcnow()) - d.started_at).total_seconds() for d in week) / 3600, 2),
                        "cycle": cycle_stats(session, m, utcnow() - timedelta(hours=1), utcnow()),
                        "sensor_values": view["sensor_values"], "data_gaps": list(dict.fromkeys(gaps))})
        return {"generated_at": iso(utcnow()), "machines": out}


# ---------------------------------------------------------------------------- reports
@router.get("/reports/daily")
def daily_report(request: Request, day: date | None = None, regenerate: bool = False, user=Depends(need("view"))):
    hub = hub_of(request)
    day = day or utcnow().date()
    key = f"daily_report:{day.isoformat()}"
    with hub.db.session(readonly=True) as session:
        cached = session.query(AgentConfiguration).filter_by(agent_id="SYSTEM", key=key).first()
        if cached and not regenerate and day < utcnow().date():
            return cached.value
        data = plant_overview(hub, session, day, day)
        start, end = window(day, day)
        numbers = {
            "kpis": data["kpis"],
            "spikes": [spike_view(session, s) for s in session.scalars(select(RejectionSpike).where(
                RejectionSpike.detected_at.between(start, end))).all()],
            "abnormalities": [to_dict(a) for a in session.scalars(select(MachineAbnormality).where(
                MachineAbnormality.detected_at.between(start, end))).all()],
            "tickets": [to_dict(t, exclude=("evidence",)) for t in session.scalars(select(MaintenanceTicket).where(
                MaintenanceTicket.created_at.between(start, end))).all()],
            "incidents": [incident_view(session, i) for i in session.scalars(select(CorrelatedIncident).where(
                CorrelatedIncident.created_at.between(start, end))).all()],
            "pareto": data["charts"]["defect_pareto"], "blocked_batches": data["blocked_batches"],
        }
    k = numbers["kpis"]
    evidence = [{"id": "EV-KPI", "kind": "kpis", "summary": str(k)}] + \
        [{"id": f"EV-SPIKE-{s['spike_key']}", "kind": "spike", "summary": f"{s['batch_id']} {s['rejection_rate']:.1f}%"} for s in numbers["spikes"]] + \
        [{"id": f"EV-INC-{i['incident_no']}", "kind": "incident", "summary": i["possible_relationship"]} for i in numbers["incidents"]]
    fallback = lambda: ReportOutput(  # noqa: E731
        headline=f"{day.isoformat()}: {k['rejection_pct'] if k['rejection_pct'] is not None else '—'}% rejection, "
                 f"{len(numbers['spikes'])} spike(s), {len(numbers['abnormalities'])} machine abnormalit"
                 f"{'y' if len(numbers['abnormalities']) == 1 else 'ies'}, {len(numbers['incidents'])} correlated incident(s)",
        narrative=(f"{k['inspected']} parts inspected, {k['rejected']} rejected. {k['running']} of {k['total_machines']} machines "
                   f"running, {k['down']} down, {k['unknown']} with unknown state. Unplanned downtime {k['downtime_hours']} h. "
                   f"{k['open_tickets']} open maintenance ticket(s), {k['pending_capa']} CAPA draft(s) pending review, "
                   f"{k['blocked_batches']} batch(es) not cleared for dispatch. Causes in linked records remain hypotheses."),
        actions_for_review=[f"Review CAPA for {s['batch_id']}" for s in numbers["spikes"] if s["capa_status"] == "Pending Human Review"][:5]
        + [f"Review incident {i['incident_no']}" for i in numbers["incidents"] if i["review_status"] == "Pending Human Review"][:5])
    try:
        output, engine = hub.llm.complete("daily manufacturing report",
                                          "You write concise plant daily reports from supplied numbers only. Never invent "
                                          "numbers or causes; causes are hypotheses until verified.",
                                          {"day": day.isoformat(), "numbers": numbers}, evidence, ReportOutput, fallback)
    except LLMUnavailable as exc:
        output, engine = fallback(), f"Rules fallback ({exc})"
    report = {"day": day.isoformat(), "generated_at": iso(utcnow()), "engine": engine, **output.model_dump(), **numbers}
    with hub.db.session() as session:
        row = session.query(AgentConfiguration).filter_by(agent_id="SYSTEM", key=key).first()
        if row:
            row.value = report
        else:
            session.add(AgentConfiguration(agent_id="SYSTEM", key=key, value=report))
    return report


# ---------------------------------------------------------------------------- notifications / admin
@router.get("/notifications")
def notifications(request: Request, recipient: str | None = None, unread: bool = False,
                  limit: int = Query(200, le=1000), user=Depends(need("notifications.read"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(Notification)
        inbox = ROLE_INBOX.get(user.role)
        if recipient:
            query = query.where(Notification.recipient == recipient)
        elif inbox and user.role not in {"administrator", "management"}:
            query = query.where(Notification.recipient == inbox)
        if user.role == "sales":
            query = query.where(Notification.recipient == "Sales")
        if unread:
            query = query.where(Notification.read_at.is_(None))
        rows = session.scalars(query.order_by(Notification.id.desc()).limit(limit)).all()
        unread_count = session.scalar(select(func.count()).select_from(Notification).where(
            Notification.read_at.is_(None), *( [Notification.recipient == inbox] if inbox and user.role not in {"administrator", "management"} else [])))
        return {"unread": unread_count, "items": [to_dict(r) for r in rows]}


@router.post("/notifications/{notification_id}/read")
def read_notification(notification_id: int, request: Request, user=Depends(need("notifications.read"))):
    with hub_of(request).db.session() as session:
        row = session.get(Notification, notification_id)
        if not row:
            raise HTTPException(404, "Notification not found")
        row.read_at = row.read_at or utcnow()
        return to_dict(row)


@router.post("/notifications/read-all")
def read_all(request: Request, user=Depends(need("notifications.read"))):
    with hub_of(request).db.session() as session:
        inbox = ROLE_INBOX.get(user.role)
        query = select(Notification).where(Notification.read_at.is_(None))
        if inbox and user.role not in {"administrator", "management"}:
            query = query.where(Notification.recipient == inbox)
        rows = session.scalars(query).all()
        for row in rows:
            row.read_at = utcnow()
        return {"marked": len(rows)}


@router.get("/data-sources")
def data_sources(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    simulated = hub.settings.demo
    with hub.db.session(readonly=True) as session:
        def last(column):
            return iso(session.scalar(select(func.max(column))))
        def count(model):
            return session.scalar(select(func.count()).select_from(model))
        return [
            {"name": "MQTT IoT sensors", "system": "MQTT broker → /api/hub/ingest/sensor-readings", "direction": "read-only",
             "status": "Simulated" if simulated else "Live", "last_record_at": last(SensorReading.observed_at), "records": count(SensorReading)},
            {"name": "MES machine states & events", "system": "MES → /api/hub/ingest/machine-status, machine-events", "direction": "read-only",
             "status": "Simulated" if simulated else "Live", "last_record_at": last(MachineEvent.occurred_at), "records": count(MachineEvent)},
            {"name": "CMMS tickets & breakdown history", "system": "CMMS → /api/hub/ingest/cmms", "direction": "read + draft-only",
             "status": "Simulated" if simulated else "Live", "last_record_at": last(BreakdownHistory.started_at), "records": count(BreakdownHistory)},
            {"name": "QMS inspections, CAPA, holds", "system": "AG-07 gateway / Excel drop → AG-07 store", "direction": "read-only",
             "status": ("Simulated" if hub.quality_service and hub.quality_service.demo else "Live") if hub.quality_service else "Unavailable",
             "last_record_at": last(Inspection.inspected_at), "records": count(Inspection)},
            {"name": "ERP work orders & batches", "system": "ERP → hub work_orders / batches", "direction": "read-only",
             "status": "Simulated" if simulated else "Live", "last_record_at": None,
             "records": count(WorkOrder)},
            {"name": "Email (SMTP)", "system": f"{hub.smtp.host}:{hub.smtp.port} ({hub.smtp.security})" if hub.smtp.configured
             else "HUB_SMTP_HOST / HUB_SMTP_FROM not set", "direction": "outbound notifications to department inboxes",
             "status": "Configured" if hub.smtp.configured else "Not configured (in-app notifications only)",
             "last_record_at": last(EmailOutbox.sent_at), "records": count(EmailOutbox)},
            {"name": "LLM provider", "system": hub.llm.name, "direction": "evidence in, drafts out",
             "status": "Configured" if hub.settings.llm_provider != "rules" else "Rules engine (no LLM key configured)",
             "last_record_at": None, "records": None},
        ] + [external_source(session, contract) for contract in integrations.CONTRACTS]


def external_source(session, contract):
    """External department fed by AG-06 / AG-07 through the event log, notifications and read-only endpoints."""
    query = select(func.count(), func.max(AgentEvent.created_at)).where(
        AgentEvent.source_agent == contract["from"], AgentEvent.event_type.in_(contract["events"]))
    records, last = session.execute(query).one()
    return {"name": f"{contract['department']} (external)", "system": f"{contract['from']} → {contract['endpoint']}",
            "direction": "outbound events + notifications (read-only for the department)", "status": "Event feed",
            "last_record_at": iso(last), "records": records, "information": contract["information"]}


@router.get("/automation/jobs")
def jobs(request: Request, limit: int = Query(200, le=1000), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(j, exclude=("result",)) | {"result_summary": j.result} for j in session.scalars(
            select(AutomationJob).order_by(AutomationJob.id.desc()).limit(limit)).all()]


@router.get("/audit")
def audit_log(request: Request, limit: int = Query(300, le=2000), user=Depends(need("audit.view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(a) for a in session.scalars(select(AuditLog).order_by(AuditLog.id.desc()).limit(limit)).all()]


@router.get("/security/summary")
def security_summary(request: Request, user=Depends(need("view"))):
    from services.ot import OT
    with hub_of(request).db.session(readonly=True) as session:
        denied = session.scalar(select(func.count()).select_from(AuditLog).where(AuditLog.allowed.is_(False)))
        return {"plc_write_attempts_by_agents": OT.write_attempts, "denied_requests": denied,
                "forbidden_actions": FORBIDDEN_ACTIONS}


# ---- simulator
@router.get("/simulator")
def simulator(request: Request, user=Depends(need("view"))):
    return hub_of(request).simulator.status()


@router.post("/simulator/{action}")
def simulator_control(action: str, request: Request, user=Depends(need("simulator.control"))):
    hub = hub_of(request)
    if action not in {"start", "pause", "reset"}:
        raise HTTPException(404, "Unknown simulator action")
    try:
        hub.simulator.control(action)
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from exc
    with hub.db.session() as session:
        audit(session, user.username, f"simulator.{action}", None, role=user.role)
    return hub.simulator.status()


@router.post("/simulator/scenarios/{scenario}")
def simulator_scenario(scenario: str, request: Request, user=Depends(need("simulator.control"))):
    hub = hub_of(request)
    try:
        result = hub.simulator.trigger(scenario)
    except KeyError as exc:
        raise HTTPException(404, "Unknown scenario") from exc
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from exc
    with hub.db.session() as session:
        audit(session, user.username, "simulator.scenario", scenario, role=user.role, result=result)
    return {"scenario": scenario, "result": result, "status": hub.simulator.status()}


# ---- users
@router.get("/users")
def users(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        rows = session.scalars(select(User).order_by(User.id)).all()
        return {"roles": [{"id": r.id, "name": r.name, "permissions": r.permissions} for r in session.scalars(select(Role)).all()],
                "permissions": PERMISSIONS, "forbidden_actions": FORBIDDEN_ACTIONS,
                "users": [{**to_dict(u, exclude=("token_hash",)),
                           "demo_token": demo_token(u.username) if u.is_demo and hub.settings.demo else None} for u in rows]}


class NewUser(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=3, max_length=80, pattern=r"^[a-zA-Z0-9_.-]+$")
    full_name: str = Field(min_length=2, max_length=160)
    role_id: str


@router.post("/users", status_code=201)
def create_user(body: NewUser, request: Request, user=Depends(need("users.manage"))):
    with hub_of(request).db.session() as session:
        if body.role_id not in ROLES:
            raise HTTPException(422, "Unknown role")
        if session.query(User).filter_by(username=body.username).first():
            raise HTTPException(409, "Username exists")
        token = secrets.token_urlsafe(24)
        session.add(User(username=body.username, full_name=body.full_name, role_id=body.role_id,
                         department_id=ROLES[body.role_id][1], token_hash=token_hash(token)))
        audit(session, user.username, "user.create", body.username, role=user.role, new_role=body.role_id)
        return {"username": body.username, "role": body.role_id, "token": token,
                "note": "Store this token now; only its hash is kept."}


@router.post("/users/{user_id}/{action}")
def user_status(user_id: int, action: str, request: Request, user=Depends(need("users.manage"))):
    if action not in {"activate", "deactivate"}:
        raise HTTPException(404, "Unknown action")
    with hub_of(request).db.session() as session:
        row = session.get(User, user_id)
        if not row:
            raise HTTPException(404, "User not found")
        if row.username == user.username and action == "deactivate":
            raise HTTPException(409, "You cannot deactivate yourself")
        row.active = action == "activate"
        audit(session, user.username, f"user.{action}", row.username, role=user.role)
        return to_dict(row, exclude=("token_hash",))


# ---- settings
SETTING_RULES = {
    ("AG-06", "stop_threshold"): (int, 1, 50), ("AG-06", "stop_window_minutes"): (int, 5, 1440),
    ("AG-06", "cycle_variation_pct"): (float, 5, 200), ("AG-06", "heartbeat_timeout_seconds"): (int, 10, 86400),
    ("AG-06", "recurring_failure_window_days"): (int, 1, 365),
    ("AG-06", "manual_entry_valid_hours"): (float, 0.5, 24),
    ("AG-07", "spike_multiplier"): (float, 1.01, 20), ("AG-07", "absolute_pct"): (float, 0.01, 100),
    ("AG-07", "default_production_window_hours"): (int, 1, 72),
    ("AG-06", "utilisation_floor_pct"): (float, 1, 100), ("AG-06", "cycle_deviation_pct"): (float, 1, 200),
    ("AG-06", "downtime_hours_7d"): (float, 0.1, 168),
    ("AG-07", "supplier_iqc_threshold_pct"): (float, 0.1, 100), ("AG-07", "supplier_min_inspected"): (int, 1, 1000000),
}


@router.get("/settings")
def get_settings(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        rows = session.scalars(select(AgentConfiguration).where(AgentConfiguration.agent_id.in_(sorted({a for a, _ in SETTING_RULES})))).all()
        machines = session.scalars(select(Machine).order_by(Machine.id)).all()
        thresholds = hub.quality_service.thresholds if hub.quality_service else None
        return {"agents": {f"{r.agent_id}.{r.key}": r.value for r in rows},
                "editable": [{"agent_id": a, "key": k, "type": t.__name__, "min": lo, "max": hi} for (a, k), (t, lo, hi) in SETTING_RULES.items()],
                "ag07_thresholds": {"multiplier": thresholds.multiplier, "absolute_pct": thresholds.absolute_pct} if thresholds else None,
                "machines": [{"id": m.id, "name": m.name, "sensors": m.sensors, "thresholds": m.thresholds,
                              "standard_cycle_s": m.standard_cycle_s, "pm_interval_hours": m.pm_interval_hours,
                              "critical": m.critical, "sole_constraint": m.sole_constraint} for m in machines],
                "runtime": {"mode": hub.settings.mode, "poll_seconds": hub.settings.poll_seconds,
                            "event_poll_seconds": hub.settings.event_poll_seconds, "worker_mode": hub.settings.worker_mode,
                            "llm": hub.llm.name}}


class SettingChange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    agent_id: str
    key: str
    value: float | int | None


def apply_quality_thresholds(hub, session):
    from services.quality.analysis import Thresholds
    if hub.quality_service is None:
        return
    rows = {r.key: r.value for r in session.scalars(select(AgentConfiguration).where(AgentConfiguration.agent_id == "AG-07")).all()}
    current = hub.quality_service.thresholds
    hub.quality_service.thresholds = Thresholds(float(rows.get("spike_multiplier") or current.multiplier),
                                                rows.get("absolute_pct", current.absolute_pct))


@router.post("/settings")
def set_setting(body: SettingChange, request: Request, user=Depends(need("settings.edit"))):
    rule = SETTING_RULES.get((body.agent_id, body.key))
    if not rule:
        raise HTTPException(422, "Setting is not editable")
    kind, low, high = rule
    value = body.value
    if value is not None:
        value = kind(value)
        if not low <= value <= high:
            raise HTTPException(422, f"Value must be between {low} and {high}")
    elif body.key != "absolute_pct":
        raise HTTPException(422, "Value required")
    hub = hub_of(request)
    with hub.db.session() as session:
        row = session.query(AgentConfiguration).filter_by(agent_id=body.agent_id, key=body.key).first()
        old = row.value if row else None
        if row:
            row.value = value
        else:
            session.add(AgentConfiguration(agent_id=body.agent_id, key=body.key, value=value))
        session.flush()
        apply_quality_thresholds(hub, session)
        audit(session, user.username, "settings.change", f"{body.agent_id}.{body.key}", role=user.role, old=old, new=value)
    return get_settings(request, user)


class MachineThresholds(BaseModel):
    model_config = ConfigDict(extra="forbid")
    thresholds: dict[str, dict[Literal["min", "max"], float]]


@router.post("/settings/machines/{machine_id}/thresholds")
def set_machine_thresholds(machine_id: str, body: MachineThresholds, request: Request, user=Depends(need("settings.edit"))):
    with hub_of(request).db.session() as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        unknown = set(body.thresholds) - set(machine.sensors)
        if unknown:
            raise HTTPException(422, f"No such sensor installed on {machine_id}: {', '.join(sorted(unknown))}")
        old = machine.thresholds
        machine.thresholds = body.thresholds
        changes = {f"sensor.{tag}": {"old": (old or {}).get(tag), "new": body.thresholds.get(tag)}
                   for tag in sorted(set(old or {}) | set(body.thresholds)) if (old or {}).get(tag) != body.thresholds.get(tag)}
        if changes:      # same history as Configure Thresholds
            from services.models import ThresholdChange
            session.add(ThresholdChange(machine_id=machine_id, changed_by=user.username, role=user.role,
                                        reason="Edited in Settings > Agent thresholds", changes=changes))
        audit(session, user.username, "settings.machine_thresholds", machine_id, role=user.role, old=old, new=body.thresholds)
        return {"machine_id": machine_id, "thresholds": machine.thresholds}


# ---------------------------------------------------------------------------- ingest (MES / MQTT bridge / CMMS)
class StatusIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    machine_id: str
    state: Literal["RUN", "IDLE", "DOWN", "UNKNOWN"]
    observed_at: datetime
    cycle_time_s: float | None = None
    utilization_pct: float | None = Field(default=None, ge=0, le=100)
    operating_hours: float | None = Field(default=None, ge=0)
    current_batch_id: str | None = None
    current_work_order_id: str | None = None


class ReadingIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    machine_id: str
    tag: Literal["temperature", "vibration", "current", "pressure"]
    value: float = Field(allow_inf_nan=False)
    unit: str = Field(min_length=1, max_length=20)
    observed_at: datetime


class MachineEventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_key: str = Field(min_length=1, max_length=120)
    machine_id: str
    event_type: Literal["STOP", "START", "CYCLE", "FAULT"]
    occurred_at: datetime
    duration_s: float | None = Field(default=None, ge=0)
    cycle_time_s: float | None = Field(default=None, gt=0)
    failure_code: str | None = None
    batch_id: str | None = None
    work_order_id: str | None = None


class CmmsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_no: str
    cmms_ref: str
    cmms_status: Literal["Open", "In Progress", "Awaiting Spare Parts", "Repair Completed", "Verification Pending", "Closed"]
    estimated_repair_minutes: float | None = Field(default=None, ge=0)
    note: str | None = None


def known_machine(session, machine_id):
    if not session.get(Machine, machine_id):
        raise HTTPException(422, f"Unknown machine {machine_id}; register it in the machine master first")


@router.post("/ingest/machine-status", status_code=202)
def ingest_status(items: list[StatusIn], request: Request, user=Depends(need("data.ingest"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        for item in items:
            known_machine(session, item.machine_id)
            status = session.get(MachineStatus, item.machine_id) or MachineStatus(machine_id=item.machine_id)
            session.add(status)
            status.reported_state, status.last_heartbeat = item.state, parse_time(item.observed_at)
            for key in ("cycle_time_s", "utilization_pct", "operating_hours", "current_batch_id", "current_work_order_id"):
                if getattr(item, key) is not None:
                    setattr(status, key, getattr(item, key))
            status.source, status.updated_at = "MES API", utcnow()
    if any(item.state == "DOWN" for item in items):
        bus.wake("AG-06")
    return {"received": len(items)}


@router.post("/ingest/sensor-readings", status_code=202)
def ingest_readings(items: list[ReadingIn], request: Request, user=Depends(need("data.ingest"))):
    with hub_of(request).db.session() as session:
        stored = 0
        for item in items:
            known_machine(session, item.machine_id)
            machine = session.get(Machine, item.machine_id)
            if item.tag not in machine.sensors:
                raise HTTPException(422, f"{item.tag} is not an installed sensor on {item.machine_id}")
            at = parse_time(item.observed_at)
            if session.scalar(select(SensorReading.id).where(SensorReading.machine_id == item.machine_id,
                                                             SensorReading.tag == item.tag, SensorReading.observed_at == at)):
                continue
            session.add(SensorReading(machine_id=item.machine_id, tag=item.tag, value=item.value, unit=item.unit,
                                      observed_at=at, source="MQTT bridge"))
            stored += 1
    return {"received": len(items), "stored": stored}


@router.post("/ingest/machine-events", status_code=202)
def ingest_events(items: list[MachineEventIn], request: Request, user=Depends(need("data.ingest"))):
    with hub_of(request).db.session() as session:
        stored = 0
        for item in items:
            known_machine(session, item.machine_id)
            if session.scalar(select(MachineEvent.id).where(MachineEvent.event_key == item.event_key)):
                continue
            data = item.model_dump()
            data["occurred_at"] = parse_time(item.occurred_at)
            session.add(MachineEvent(**data, source="MES API"))
            if item.event_type in {"STOP", "FAULT"} and item.duration_s:
                session.add(DowntimeRecord(record_key=f"{item.event_key}-DT", machine_id=item.machine_id,
                                           started_at=data["occurred_at"], ended_at=data["occurred_at"] + timedelta(seconds=item.duration_s),
                                           duration_s=item.duration_s, reason="Unplanned stop", failure_code=item.failure_code))
            stored += 1
    bus.wake("AG-06")
    return {"received": len(items), "stored": stored}


@router.post("/ingest/cmms", status_code=202)
def ingest_cmms(items: list[CmmsIn], request: Request, user=Depends(need("data.ingest"))):
    with hub_of(request).db.session() as session:
        for item in items:
            ticket = get_ticket(session, item.ticket_no)
            ticket.cmms_ref, ticket.cmms_status = item.cmms_ref, item.cmms_status
            if item.estimated_repair_minutes is not None:
                ticket.estimated_repair_minutes = item.estimated_repair_minutes
            if item.note:
                ticket.repair_progress = ticket.repair_progress + [{"at": iso(utcnow()), "by": f"CMMS {item.cmms_ref}", "note": item.note}]
            # repair progress synchronised from CMMS (kept with source "CMMS"); closure stays a supervisor decision
            from agents.maintenance_agent import config as agent_config
            from services.models import RepairUpdate
            repair_states = {"In Progress", "Awaiting Spare Parts", "Repair Completed", "Verification Pending"}
            synced = (item.cmms_status in repair_states and ticket.status in {"Approved", *repair_states}
                      and agent_config(session, "cmms_sync_enabled", False))
            if synced:
                ticket.status = item.cmms_status
            if item.note or synced:
                session.add(RepairUpdate(ticket_id=ticket.id, status=item.cmms_status if synced else ticket.status,
                                         remarks=item.note or f"CMMS status {item.cmms_status}", source="CMMS",
                                         entered_by=f"CMMS {item.cmms_ref}"[:60]))
    bus.wake("AG-06")
    return {"received": len(items)}


from routes import integrations as integrations_api  # noqa: E402,F401  (external department contracts: Master, Production, Logistics, Procurement, Sales)
from routes import email_settings as email_api  # noqa: E402,F401  (registers /email configuration, test and outbox routes)
from routes import manual_entry as manual_api  # noqa: E402,F401  (manual machine log, abnormality reports, entry history)
from routes import maintenance as ag06_api  # noqa: E402,F401  (AG-06 machine master, thresholds, readings, breakdowns, repairs, PM records, reviews, return to service)
from routes import auth as auth_api  # noqa: E402,F401  (static sign-in: pick a role, type the password)
from routes import live as live_api  # noqa: E402,F401  (live machine feed every few seconds for Live Monitoring)


# ---------------------------------------------------------------------------- websocket
class Broadcaster:
    def __init__(self, hub):
        self.hub = hub
        self.clients = set()
        self.cursors = None

    def _poll(self):
        with self.hub.db.session(readonly=True) as session:
            if self.cursors is None:
                self.cursors = {
                    "log": session.scalar(select(func.max(AgentExecutionLog.id))) or 0,
                    "event": session.scalar(select(func.max(AgentEvent.id))) or 0,
                    "notification": session.scalar(select(func.max(Notification.id))) or 0,
                }
                return []
            messages = []
            for kind, model, render in (("log", AgentExecutionLog, to_dict), ("event", AgentEvent, bus.event_dict),
                                        ("notification", Notification, to_dict)):
                rows = session.scalars(select(model).where(model.id > self.cursors[kind]).order_by(model.id).limit(200)).all()
                for row in rows:
                    messages.append({"type": kind, "data": render(row)})
                if rows:
                    self.cursors[kind] = rows[-1].id
            return messages

    async def run(self, stopping):
        while not stopping.is_set():
            try:
                messages = await asyncio.to_thread(self._poll)
                for message in messages:
                    for client in list(self.clients):
                        try:
                            await client.send_json(message)
                        except Exception:
                            self.clients.discard(client)
            except Exception:
                pass
            try:
                await asyncio.wait_for(stopping.wait(), 1.0)
            except TimeoutError:
                pass


@router.websocket("/ws")
async def websocket(ws: WebSocket, token: str = ""):
    hub = ws.app.state.hub
    with hub.db.session(readonly=True) as session:
        user = resolve(session, token)
    if user is None and not hub.settings.demo:
        await ws.close(code=4401)
        return
    await ws.accept()
    ws.app.state.hub_broadcaster.clients.add(ws)
    try:
        await ws.send_json({"type": "hello", "data": {"user": user.username if user else "anonymous-viewer"}})
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        ws.app.state.hub_broadcaster.clients.discard(ws)


# ---------------------------------------------------------------------------- installation
def install(app: FastAPI, settings=None, start_workers=None, hub_factory=None):
    """Mount the hub on the AG-07 FastAPI app and run its workers inside the app lifespan."""
    inner = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with inner(application) as state:
            hub_settings = settings or load_settings()
            quality = getattr(application.state, "quality", None)
            hub = hub_factory(hub_settings, quality) if hub_factory else await asyncio.to_thread(Hub, hub_settings, quality)
            hub.ag07_automation = getattr(application.state, "automation", None)
            hub.ag07_wake = getattr(application.state, "wake", None)
            with hub.db.session() as session:
                apply_quality_thresholds(hub, session)
            application.state.hub = hub
            broadcaster = Broadcaster(hub)
            application.state.hub_broadcaster = broadcaster
            stopping = asyncio.Event()
            task = asyncio.create_task(broadcaster.run(stopping))
            run_workers = start_workers if start_workers is not None else hub_settings.worker_mode == "thread"
            if run_workers:
                hub.start_workers()
            try:
                yield state
            finally:
                stopping.set()
                await task
                await asyncio.to_thread(hub.stop_workers)

    app.router.lifespan_context = lifespan
    app.include_router(router)
    return app
