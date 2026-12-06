"""Manual entry (registered on the hub router, ``/api/hub``).

* Machine master, thresholds, readings, breakdowns, repair progress, maintenance records, alert reviews and
  return to service live in ``ag06_api`` (this module keeps the older machine log and abnormality report).
* Machine log: state, stops / downtime, cycle time, operating hours and sensor readings entered by a person
  (``data.manual``). State is accepted only for machines whose data source is "manual"; machines connected to
  MES / IoT get their state from there.
* Abnormality report: what a person saw, heard or smelt at a machine (``data.manual``). AG-06 handles it like a
  detected abnormality: ticket draft for supervisor review, notifications, machine.abnormal to AG-07.

Everything is stored in the hub database, labelled with who entered it, audited, and never marked as simulated.
Nothing here controls a machine: these are records, not commands.
"""
import secrets
from datetime import datetime, timedelta
from typing import Literal

from fastapi import Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select

from services import bus
from routes.hub import hub_of, need, router, to_dict
from services.db import iso, parse_time, utcnow
from agents.maintenance_agent import MANUAL_TYPES, SENSOR_UNITS, config, fed_by_people
from services.models import AuditLog, DowntimeRecord, Machine, MachineEvent, MachineStatus, MaintenanceTicket, SensorReading
from services.security import audit

SENSOR_TAGS = ("temperature", "vibration", "current", "pressure")
PROCESSES = ("casting", "machining", "forming", "assembly", "testing", "painting", "welding", "other")
# reason -> planned?  Planned time (changeover, PM, breaks) does not count as unplanned downtime or as a stoppage.
STOP_REASONS = {"Breakdown": False, "Minor stop": False, "Material wait": False, "Tool change": False,
                "No operator": False, "Power failure": False, "Quality check": True, "Changeover": True,
                "Planned maintenance": True, "Shift break": True}
SEVERITIES = ("low", "medium", "high", "critical")
ENTRY_ACTIONS = ("machine.create", "machine.update", "machine.deactivate", "machine.activate", "threshold.update",
                 "manual.machine_log", "manual.abnormality_report", "manual.reading", "manual.reading_import",
                 "breakdown.report", "repair.update", "maintenance.activity", "alert.review", "rts.request", "rts.approve",
                 "rts.reject")
CODE = r"^[A-Za-z0-9][A-Za-z0-9 _./-]{0,39}$"


def entered_by(user):
    return user.full_name or user.username


def checked_time(value, field="observed_at"):
    """Entries are about the recent past: not in the future, not older than 7 days."""
    now = utcnow()
    at = parse_time(value) if value else now
    if at > now + timedelta(minutes=5):
        raise HTTPException(422, f"{field} cannot be in the future")
    if at < now - timedelta(days=7):
        raise HTTPException(422, f"{field} is more than 7 days ago; older history must come from the source system")
    return at


# ---------------------------------------------------------------------------- options for the forms
@router.get("/manual/options")
def manual_options(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        valid_hours = config(session, "manual_entry_valid_hours", 8)
    return {"abnormality_types": [{"id": k, "label": v} for k, v in MANUAL_TYPES.items()],
            "severities": list(SEVERITIES), "processes": list(PROCESSES),
            "sensors": [{"tag": t, "unit": SENSOR_UNITS[t]} for t in SENSOR_TAGS],
            "stop_reasons": [{"reason": r, "planned": p} for r, p in STOP_REASONS.items()],
            "manual_entry_valid_hours": valid_hours}


# ---------------------------------------------------------------------------- machine log (state, stops, readings)
class StopIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: Literal[tuple(STOP_REASONS)]
    started_at: datetime | None = None
    minutes: float | None = Field(default=None, gt=0, le=1440)
    ongoing: bool = False
    failure_code: str | None = Field(default=None, pattern=CODE)

    @model_validator(mode="after")
    def duration(self):
        if not self.ongoing and self.minutes is None:
            raise ValueError("give the stop duration in minutes, or mark it as still ongoing")
        return self


class MachineLogIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str
    observed_at: datetime | None = None
    state: Literal["RUN", "IDLE", "DOWN"] | None = None
    utilization_pct: float | None = Field(default=None, ge=0, le=100)
    cycle_time_s: float | None = Field(default=None, gt=0, le=86400)
    operating_hours: float | None = Field(default=None, ge=0)
    current_batch_id: str | None = Field(default=None, pattern=CODE)
    stop: StopIn | None = None
    readings: dict[Literal[SENSOR_TAGS], float] = Field(default_factory=dict)
    note: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def something(self):
        if not any([self.state, self.utilization_pct is not None, self.cycle_time_s, self.operating_hours is not None,
                    self.current_batch_id, self.stop, self.readings]):
            raise ValueError("enter at least one value: state, utilisation, cycle time, hours, batch, stop or a reading")
        return self


@router.post("/manual/machine-log", status_code=201)
def machine_log(body: MachineLogIn, request: Request, user=Depends(need("data.manual"))):
    hub = hub_of(request)
    who = entered_by(user)
    source = f"Manual - {who}"[:40]
    at = checked_time(body.observed_at)
    stored = []
    with hub.db.session() as session:
        machine = session.get(Machine, body.machine_id)
        if not machine:
            raise HTTPException(404, f"Unknown machine {body.machine_id}; add it to the machine master first")
        status = session.get(MachineStatus, machine.id)
        if status is None:
            status = MachineStatus(machine_id=machine.id, state="UNKNOWN", is_simulated=False)
            session.add(status)
        status_fields = [f for f in ("state", "utilization_pct", "operating_hours", "current_batch_id") if getattr(body, f) is not None]
        if status_fields and not fed_by_people(machine):
            raise HTTPException(422, f"{machine.id} gets its state, utilisation, hours and batch from MES / IoT automatically. "
                                     "You can still enter stops, cycle times, readings or report an abnormality.")
        for tag in body.readings:
            if tag not in machine.sensors:
                raise HTTPException(422, f"{tag} is not an installed sensor on {machine.id}; no value can be stored for it")
        if body.operating_hours is not None and status.operating_hours is not None and body.operating_hours < status.operating_hours:
            raise HTTPException(422, f"Operating hours cannot go down (current counter {status.operating_hours:g} h)")

        if body.state:
            previous = status.reported_state
            status.reported_state, status.last_heartbeat = body.state, at
            if body.state == "RUN":       # machine running again: close downtime left open by earlier entries
                for record in session.scalars(select(DowntimeRecord).where(
                        DowntimeRecord.machine_id == machine.id, DowntimeRecord.ended_at.is_(None))).all():
                    record.ended_at = max(at, record.started_at)
                    record.duration_s = (record.ended_at - record.started_at).total_seconds()
                    stored.append(f"closed downtime {record.reason}")
            elif body.state == "DOWN" and not body.stop and not session.scalar(select(DowntimeRecord.id).where(
                    DowntimeRecord.machine_id == machine.id, DowntimeRecord.ended_at.is_(None))):
                session.add(DowntimeRecord(record_key=f"MAN-{machine.id}-DOWN-{at:%Y%m%d%H%M%S}", machine_id=machine.id,
                                           started_at=at, reason="Unplanned stop (reported DOWN)", planned=False))
            stored.append(f"state {previous or 'none'} -> {body.state}")
        for field in ("utilization_pct", "operating_hours", "current_batch_id"):
            value = getattr(body, field)
            if value is not None:
                setattr(status, field, value)
                stored.append(field)
        if status_fields:
            status.source, status.updated_at = source, utcnow()
            if not body.state:
                status.last_heartbeat = status.last_heartbeat or at
        if body.cycle_time_s:
            session.add(MachineEvent(event_key=f"MAN-{machine.id}-CYCLE-{at.isoformat()}-{secrets.token_hex(3)}",
                                     machine_id=machine.id, event_type="CYCLE", occurred_at=at, cycle_time_s=body.cycle_time_s,
                                     batch_id=status.current_batch_id, details=body.note, source=source))
            if fed_by_people(machine):
                status.cycle_time_s = body.cycle_time_s
            stored.append("cycle time")
        if body.stop:
            stop = body.stop
            start = checked_time(stop.started_at, "stop started_at") if stop.started_at else at
            end = None if stop.ongoing else start + timedelta(minutes=stop.minutes)
            planned = STOP_REASONS[stop.reason]
            key = f"MAN-{machine.id}-STOP-{start:%Y%m%d%H%M%S}-{secrets.token_hex(3)}"
            if not planned:   # planned time is not a stoppage for AG-06's repeated-stoppage rule
                session.add(MachineEvent(event_key=key, machine_id=machine.id,
                                         event_type="FAULT" if stop.reason == "Breakdown" else "STOP", occurred_at=start,
                                         duration_s=(end - start).total_seconds() if end else None,
                                         failure_code=stop.failure_code, batch_id=status.current_batch_id,
                                         details=body.note or stop.reason, source=source))
            session.add(DowntimeRecord(record_key=f"{key}-DT", machine_id=machine.id, started_at=start, ended_at=end,
                                       duration_s=(end - start).total_seconds() if end else None, reason=stop.reason,
                                       failure_code=stop.failure_code, planned=planned))
            stored.append(f"{'planned' if planned else 'unplanned'} stop ({stop.reason})")
        for tag, value in body.readings.items():
            if session.scalar(select(SensorReading.id).where(SensorReading.machine_id == machine.id,
                                                             SensorReading.tag == tag, SensorReading.observed_at == at)):
                continue
            session.add(SensorReading(machine_id=machine.id, tag=tag, value=value, unit=SENSOR_UNITS[tag], observed_at=at, source=source))
            stored.append(f"{tag} {value:g} {SENSOR_UNITS[tag]}")
        entry = body.model_dump(mode="json", exclude_none=True)
        audit(session, user.username, "manual.machine_log", machine.id, role=user.role, entry=entry, stored=stored)
        bus.notify(session, ["Maintenance"], f"Machine log entry: {machine.id}", f"{who} entered for {machine.id}: "
                   f"{', '.join(stored)}.", source="HUB", dedupe_key=f"new:machine-log:{machine.id}:{at.timestamp():.0f}",
                   severity="info", ref_type="machine", ref_id=machine.id)
        bus.log(session, "AG-06", f"manual-{secrets.token_hex(4)}", "manual",
                f"Manual entry for {machine.id} by {who}: {', '.join(stored)}", machine_id=machine.id)
    bus.wake("AG-06")
    return {"machine_id": body.machine_id, "observed_at": iso(at), "stored": stored,
            "note": "Saved. AG-06 checks these records in its next cycle (abnormality rules run on manual data too)."}


# ---------------------------------------------------------------------------- abnormality report
class AbnormalityReportIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str
    abnormality_type: Literal[tuple(MANUAL_TYPES)]
    severity: Literal[SEVERITIES]
    description: str = Field(min_length=5, max_length=2000)
    observed_at: datetime | None = None
    batch_id: str | None = Field(default=None, pattern=CODE)


@router.post("/manual/abnormalities", status_code=201)
def report_abnormality(body: AbnormalityReportIn, request: Request, user=Depends(need("data.manual"))):
    hub = hub_of(request)
    at = checked_time(body.observed_at)
    with hub.db.session() as session:
        machine = session.get(Machine, body.machine_id)
        if not machine:
            raise HTTPException(404, f"Unknown machine {body.machine_id}; add it to the machine master first")
        row, created = hub.maintenance.report_abnormality(
            session, f"manual-{secrets.token_hex(4)}", machine, body.abnormality_type, body.severity, at,
            body.description, entered_by(user), affected_batch=body.batch_id)
        ticket = next((t for t in session.scalars(select(MaintenanceTicket).where(
            MaintenanceTicket.machine_id == machine.id).order_by(MaintenanceTicket.id.desc()).limit(20)).all()
            if row.id in (t.evidence or {}).get("related_abnormalities", [])), None)
        audit(session, user.username, "manual.abnormality_report", machine.id, role=user.role,
              entry=body.model_dump(mode="json", exclude_none=True), abnormality_id=row.id, created=created,
              ticket=ticket.ticket_no if ticket else None)
        bus.wake_after_commit(session)
        return {"abnormality": to_dict(row), "created": created, "ticket_no": ticket.ticket_no if ticket else None,
                "message": (f"Reported as {row.priority}. " if created else f"Added to open abnormality #{row.id}. ")
                + (f"Ticket draft {ticket.ticket_no} waits for supervisor review." if ticket else "")}


# ---------------------------------------------------------------------------- recent entries
@router.get("/manual/entries")
def manual_entries(request: Request, limit: int = Query(50, ge=1, le=500), machine: str | None = None,
                   user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(AuditLog).where(AuditLog.action.in_(ENTRY_ACTIONS), AuditLog.allowed.is_(True))
        if machine:
            query = query.where(AuditLog.target == machine)
        return [{"id": r.id, "at": iso(r.created_at), "by": r.actor, "role": r.actor_role, "action": r.action,
                 "machine_id": None if r.action == "manual.reading_import" else (r.details or {}).get("machine") or r.target,
                 "details": r.details}
                for r in session.scalars(query.order_by(AuditLog.id.desc()).limit(limit)).all()]
