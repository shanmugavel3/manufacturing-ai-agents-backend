"""AG-06 manual data entry (registered on the hub router, ``/api/hub``), per AG-06 BRD v1.0.

Every form saves a database record first, labelled with who entered it and its data source (Manual / Imported),
writes the audit trail, then publishes an event to AG-06 (``machine.reading.recorded``, ``machine.readings.imported``,
``machine.breakdown.reported``, ``maintenance.repair.updated``, ``maintenance.activity.recorded``). AG-06 processes the
event within seconds: validation, threshold checks, abnormalities, ticket drafts, notifications, AG-07 hand-off, risk
and preventive-maintenance recommendations.

People decide: tickets are approved and closed only by a Maintenance Supervisor, recommendations wait for approval,
return to service is confirmed by a supervisor and refused while a blocking ticket is open. Nothing here starts, stops
or writes to a machine, and no value is ever filled in for a measurement that was not taken.
"""
import base64
import binascii
import csv
import io
import re
import secrets
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from typing import Literal

from fastapi import Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy import func, select

from services import bus
from routes.hub import get_ticket, hub_of, need, router, to_dict
from services.db import iso, parse_time, utcnow
from agents.maintenance_agent import (
    BREAKDOWN_CAUSES, CLOSED_TICKET, RULE_DEFAULTS, SENSOR_UNITS, TICKET_STATUSES, config, fed_by_people, open_tickets,
    source_label,
)
from services.models import (
    AlertReview, Attachment, BreakdownReport, DowntimeRecord, Machine, MachineAbnormality, MachineReading, MachineStatus,
    MaintenanceActivity, MaintenanceTicket, PreventiveMaintenance, ReadingImport, RepairUpdate, ReturnToServiceRequest,
    ThresholdChange,
)
from services.security import audit

SENSOR_TAGS = ("temperature", "vibration", "current", "pressure")
READING_SENSORS = ("temperature", "vibration", "current")
MACHINE_TYPES = ("VMC", "CNC", "Press", "Casting", "Other")
TYPE_PROCESS = {"VMC": "machining", "CNC": "machining", "Press": "forming", "Casting": "casting", "Other": "other"}
PROCESSES = ("casting", "machining", "forming", "assembly", "testing", "painting", "welding", "other")
DATA_SOURCES = ("MES", "IoT", "CSV", "Manual")
CRITICALITY = ("Low", "Medium", "High")
SHIFTS = ("A", "B", "C", "General")
STATES = ("RUN", "IDLE", "DOWN", "UNKNOWN")
MEASUREMENT_SOURCES = ("Machine HMI / counter", "Handheld instrument", "Visual check / logbook", "Portable data logger",
                       "Imported file", "Other")
BREAKDOWN_TYPES = (*BREAKDOWN_CAUSES, "Other")
CONDITIONS = ("Stopped", "Running with fault", "Running at reduced speed", "Unsafe - isolated")
SYMPTOMS = ("Abnormal noise", "Excess vibration", "Overheating", "Smoke or burning smell", "Leak", "Alarm on HMI",
            "Will not start", "Stops intermittently", "Poor part quality", "Tripped breaker", "Other")
PRIORITIES = ("P1", "P2", "P3")
REPAIR_STATUSES = ("In Progress", "Awaiting Spare Parts", "Repair Completed", "Verification Pending")
OPEN_WORK = {"Approved", *REPAIR_STATUSES}
MAINTENANCE_TYPES = ("Preventive", "Corrective", "Condition-based", "Inspection", "Lubrication", "Calibration",
                     "Statutory inspection")
DEFAULT_CHECKLIST = ("Guards and safety devices", "Lubrication points", "Belts, chains and couplings", "Hydraulic / pneumatic leaks",
                     "Electrical panel and cables", "Coolant / oil level", "Abnormal noise or vibration", "Cleanliness")
VERDICTS = {"true_alert": "True alert", "false_alarm": "False alarm", "investigate": "Further investigation required"}
RULE_SPECS = {   # key: (type, min, max, label)
    "cycle_deviation_pct": (float, 1, 200, "Maximum cycle time deviation (%)"),
    "cycle_stdev_s": (float, 0.1, 3600, "Cycle time standard deviation threshold (s)"),
    "min_utilisation_pct": (float, 1, 100, "Minimum utilisation (%)"),
    "max_downtime_minutes": (float, 1, 10080, "Maximum downtime duration (min)"),
    "max_stoppages": (int, 1, 100, "Maximum stoppage count"),
    "stoppage_window_minutes": (int, 5, 1440, "Stoppage monitoring window (min)"),
    "heartbeat_timeout_seconds": (int, 10, 86400, "Heartbeat timeout (s)"),
}
CODE = r"^[A-Za-z0-9][A-Za-z0-9 _./-]{0,39}$"
ATTACHMENT_TYPES = {"image/jpeg", "image/png", "image/webp", "image/gif", "application/pdf", "text/plain", "text/csv",
                    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"}
MAX_ATTACHMENT = 5 * 1024 * 1024
MAX_IMPORT_ROWS = 5000


# ---------------------------------------------------------------------------- helpers
def who(user):
    return user.full_name or user.username


def past(value, field, max_days):
    """Records describe the past: not in the future (5 min clock tolerance) and not older than max_days."""
    now = utcnow()
    at = parse_time(value)
    if at > now + timedelta(minutes=5):
        raise HTTPException(422, f"{field} cannot be in the future")
    if at < now - timedelta(days=max_days):
        raise HTTPException(422, f"{field} is more than {max_days} days ago")
    return at


def as_datetime(value):
    return datetime.combine(value, time()) if isinstance(value, date) and not isinstance(value, datetime) else parse_time(value)


def active_machine(session, machine_id):
    machine = session.get(Machine, machine_id)
    if machine is None:
        raise HTTPException(404, f"Unknown machine {machine_id}; add it in Settings > Machine master first")
    if not machine.active:
        raise HTTPException(409, f"{machine_id} is deactivated; reactivate it in the machine master to record data")
    return machine


def next_no(session, model, column, prefix):
    count = session.scalar(select(func.count()).select_from(model)) or 0
    return f"{prefix}-{utcnow():%y%m}-{count + 1:04d}"


def shift_of(at):
    hour = at.hour
    return "A" if 6 <= hour < 14 else "B" if 14 <= hour < 22 else "C"


def notify_new(session, title, body, *, kind, ref, severity="info", recipients=("Maintenance",)):
    """In-app notification (and email copy, see mailer) that a person created a new record in the hub."""
    bus.notify(session, list(recipients), title[:240], body, source="HUB", dedupe_key=f"new:{kind}:{ref}"[:150],
               severity=severity, ref_type=kind, ref_id=str(ref)[:80])


def publish_record(session, event_type, key, machine_id, payload):
    """Persistent event for AG-06 (retried with backoff, then dead-lettered); the API never waits for the agent."""
    bus.publish(session, event_type, "HUB", target="AG-06", dedupe_key=f"{event_type}:{key}",
                correlation_id=bus.new_correlation_id(), machine_id=machine_id, payload=payload)


class AttachmentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    filename: str = Field(min_length=1, max_length=200)
    content_type: str = Field(min_length=3, max_length=100)
    data_base64: str = Field(min_length=4)


def store_attachments(session, owner_type, owner_id, files, user):
    stored = []
    for item in files:
        if item.content_type not in ATTACHMENT_TYPES:
            raise HTTPException(422, f"{item.filename}: file type {item.content_type} is not allowed "
                                     "(photos, PDF, text, CSV, Word or Excel only)")
        try:
            data = base64.b64decode(item.data_base64, validate=True)
        except (binascii.Error, ValueError):
            raise HTTPException(422, f"{item.filename}: the file content is not valid base64") from None
        if not data or len(data) > MAX_ATTACHMENT:
            raise HTTPException(422, f"{item.filename}: files must be between 1 byte and 5 MB")
        name = re.sub(r"[^A-Za-z0-9._ -]", "_", item.filename).strip() or "file"
        row = Attachment(owner_type=owner_type, owner_id=owner_id, filename=name[:200], content_type=item.content_type,
                         size=len(data), data=data, uploaded_by=user.username)
        session.add(row)
        session.flush()
        stored.append({"id": row.id, "filename": row.filename, "size": row.size})
    return stored


def attachments_of(session, owner_type, owner_ids):
    found = defaultdict(list)
    if owner_ids:
        for row in session.execute(select(Attachment.id, Attachment.owner_id, Attachment.filename, Attachment.content_type,
                                          Attachment.size, Attachment.created_at).where(
                Attachment.owner_type == owner_type, Attachment.owner_id.in_(list(owner_ids)))).all():
            found[row.owner_id].append({"id": row.id, "filename": row.filename, "content_type": row.content_type,
                                        "size": row.size, "uploaded_at": iso(row.created_at)})
    return found


@router.get("/attachments/{attachment_id}")
def download_attachment(attachment_id: int, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.get(Attachment, attachment_id)
        if row is None:
            raise HTTPException(404, "Attachment not found")
        return Response(content=row.data, media_type=row.content_type,
                        headers={"Content-Disposition": f'attachment; filename="{row.filename}"',
                                 "X-Content-Type-Options": "nosniff"})


# ---------------------------------------------------------------------------- form options
@router.get("/ag06/options")
def ag06_options(request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        defaults = {key: (config(session, spec[0], spec[1](hub.settings)) if spec else None)
                    for key, spec in RULE_DEFAULTS.items()}
        cmms_sync = bool(config(session, "cmms_sync_enabled", False))
        valid_hours = config(session, "manual_entry_valid_hours", 8)
    return {"machine_types": list(MACHINE_TYPES), "data_sources": list(DATA_SOURCES), "criticality": list(CRITICALITY),
            "processes": list(PROCESSES), "sensors": [{"tag": t, "unit": SENSOR_UNITS[t]} for t in SENSOR_TAGS],
            "reading_sensors": list(READING_SENSORS), "shifts": list(SHIFTS), "states": list(STATES),
            "measurement_sources": list(MEASUREMENT_SOURCES), "breakdown_types": list(BREAKDOWN_TYPES),
            "conditions": list(CONDITIONS), "symptoms": list(SYMPTOMS), "priorities": list(PRIORITIES),
            "repair_statuses": list(REPAIR_STATUSES), "ticket_statuses": TICKET_STATUSES,
            "maintenance_types": list(MAINTENANCE_TYPES), "default_checklist": list(DEFAULT_CHECKLIST),
            "verdicts": [{"id": k, "label": v} for k, v in VERDICTS.items()],
            "rules": [{"key": k, "type": t.__name__, "min": lo, "max": hi, "label": label, "plant_default": defaults.get(k)}
                      for k, (t, lo, hi, label) in RULE_SPECS.items()],
            "risk_levels_default": defaults["risk_levels"], "cmms_sync_enabled": cmms_sync,
            "manual_entry_valid_hours": valid_hours, "import_columns": IMPORT_COLUMNS}


# ---------------------------------------------------------------------------- machine master
class Limit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    min: float | None = Field(default=None, allow_inf_nan=False)
    max: float | None = Field(default=None, allow_inf_nan=False)

    @model_validator(mode="after")
    def ordered(self):
        if self.min is None and self.max is None:
            raise ValueError("a limit needs a min or a max")
        if self.min is not None and self.max is not None and self.min >= self.max:
            raise ValueError("min must be below max")
        return self


class MachineFields(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=160)
    machine_type: Literal[MACHINE_TYPES]
    plant: str = Field(min_length=1, max_length=80)
    line: str = Field(min_length=1, max_length=60)
    location: str | None = Field(default=None, max_length=120)
    manufacturer: str | None = Field(default=None, max_length=120)
    model_number: str | None = Field(default=None, max_length=80)
    installed_on: date | None = None
    standard_cycle_s: float = Field(gt=0, le=86400)
    planned_hours_per_day: float = Field(gt=0, le=24)
    criticality: Literal[CRITICALITY] = "Medium"
    critical: bool = False                      # safety-critical
    sole_constraint: bool = False
    sensors: list[Literal[SENSOR_TAGS]] = Field(default_factory=list)
    thresholds: dict[Literal[SENSOR_TAGS], Limit] | None = None
    data_source: Literal[DATA_SOURCES]
    pm_interval_hours: float | None = Field(default=None, gt=0, le=100000)
    last_maintenance_at: date | None = None
    next_inspection_due: date | None = None
    process: Literal[PROCESSES] | None = None
    notes: str | None = Field(default=None, max_length=2000)

    @field_validator("data_source", mode="before")
    @classmethod
    def legacy_source(cls, value):
        return {"manual": "Manual", "automatic": "MES"}.get(value, value)

    @model_validator(mode="after")
    def consistent(self):
        self.sensors = sorted(set(self.sensors))
        if self.thresholds:
            missing = sorted(set(self.thresholds) - set(self.sensors))
            if missing:
                raise ValueError(f"limits given for sensors that are not configured: {', '.join(missing)}")
        today = utcnow().date()
        for field in ("installed_on", "last_maintenance_at"):
            if getattr(self, field) and getattr(self, field) > today:
                raise ValueError(f"{field.replace('_', ' ')} cannot be in the future")
        return self

    def values(self):
        data = self.model_dump(exclude={"thresholds", "id"})
        data["process"] = self.process or TYPE_PROCESS[self.machine_type]
        for field in ("installed_on", "last_maintenance_at", "next_inspection_due"):
            data[field] = as_datetime(data[field]) if data[field] else None
        return data


class MachineIn(MachineFields):
    id: str = Field(pattern=r"^[A-Z0-9][A-Z0-9-]{1,23}$", description="Upper-case letters, digits and '-', e.g. VMC-05")


def machine_master_dict(session, machine):
    status = session.get(MachineStatus, machine.id)
    return {**to_dict(machine), "state": status.state if status else "UNKNOWN",
            "state_source": source_label(status.source, status.is_simulated) if status else None,
            "last_data_at": iso(status.last_heartbeat) if status else None,
            "data_source_label": "Simulated" if machine.is_simulated else machine.data_source}


def _plain(value):
    return iso(value) if isinstance(value, datetime) else value


@router.get("/machines")
def machine_master(request: Request, include_inactive: bool = True, q: str | None = Query(None, max_length=80),
                   user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(Machine).order_by(Machine.id)
        if not include_inactive:
            query = query.where(Machine.active.is_(True))
        rows = [machine_master_dict(session, m) for m in session.scalars(query).all()]
    if q:
        needle = q.lower()
        rows = [r for r in rows if needle in " ".join(str(r.get(k) or "") for k in ("id", "name", "plant", "line", "location",
                                                                                  "machine_type", "manufacturer")).lower()]
    return rows


@router.post("/machines", status_code=201)
def create_machine(body: MachineIn, request: Request, user=Depends(need("machine.manage"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        if session.get(Machine, body.id):
            raise HTTPException(409, f"Machine ID {body.id} already exists; edit that machine instead")
        values = body.values()
        thresholds = {t: {k: v for k, v in limit.model_dump().items() if v is not None} for t, limit in (body.thresholds or {}).items()}
        machine = Machine(**values, id=body.id, thresholds=thresholds, rules={}, hours_at_last_pm=0, active=True,
                          is_simulated=False, updated_at=utcnow())
        status = MachineStatus(machine_id=body.id, state="UNKNOWN", is_simulated=False,
                               source="Waiting for first manual entry" if body.data_source in ("Manual", "CSV")
                               else f"Waiting for {body.data_source}")
        session.add_all([machine, status])
        session.flush()
        audit(session, user.username, "machine.create", body.id, role=user.role,
              new={k: _plain(v) for k, v in values.items()})
        notify_new(session, f"New machine added: {body.id}", f"{body.id} ({body.name}) was added to the machine master by "
                   f"{who(user)}. Data source: {body.data_source}. State stays UNKNOWN until the first reading.",
                   kind="machine", ref=body.id, recipients=("Maintenance", "Production", "Master"))
        bus.log(session, "AG-06", f"master-{secrets.token_hex(4)}", "machine", f"{body.id} ({body.name}) added to the machine "
                f"master by {who(user)}; state UNKNOWN until the first {'manual reading' if fed_by_people(machine) else body.data_source + ' signal'}")
        return machine_master_dict(session, machine)


@router.put("/machines/{machine_id}")
def update_machine(machine_id: str, body: MachineFields, request: Request, user=Depends(need("machine.manage"))):
    with hub_of(request).db.session() as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        changes = {}
        for key, value in body.values().items():
            old = getattr(machine, key)
            if old != value:
                changes[key] = {"old": _plain(old), "new": _plain(value)}
                setattr(machine, key, value)
        if body.thresholds is not None:
            new = {t: {k: v for k, v in limit.model_dump().items() if v is not None} for t, limit in body.thresholds.items()}
            if new != machine.thresholds:
                changes["thresholds"] = {"old": machine.thresholds, "new": new}
                machine.thresholds = new
        dropped = {t: l for t, l in (machine.thresholds or {}).items() if t not in machine.sensors}
        if dropped:                      # a sensor was removed: its limit goes too (kept in the history)
            machine.thresholds = {t: l for t, l in machine.thresholds.items() if t in machine.sensors}
            session.add(ThresholdChange(machine_id=machine_id, changed_by=user.username, role=user.role,
                                        reason="Sensor removed from the machine master",
                                        changes={f"sensor.{t}": {"old": l, "new": None} for t, l in dropped.items()}))
        if changes:
            machine.updated_at = utcnow()
            audit(session, user.username, "machine.update", machine_id, role=user.role, changes=changes)
        return {**machine_master_dict(session, machine), "changed": sorted(changes)}


class StatusChange(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    reason: str = Field(min_length=3, max_length=500)


@router.post("/machines/{machine_id}/{action}")
def machine_status_change(machine_id: str, action: Literal["deactivate", "activate"], body: StatusChange, request: Request,
                          user=Depends(need("machine.manage"))):
    with hub_of(request).db.session() as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        if action == "deactivate":
            if not machine.active:
                raise HTTPException(409, f"{machine_id} is already deactivated")
            blocking = open_tickets(session, machine_id)
            if blocking:
                raise HTTPException(409, f"{machine_id} has open ticket(s) {', '.join(t.ticket_no for t in blocking)}; "
                                         "close them before deactivating")
            machine.active, machine.deactivated_reason = False, body.reason
        else:
            if machine.active:
                raise HTTPException(409, f"{machine_id} is already active")
            machine.active, machine.deactivated_reason = True, None
        machine.updated_at = utcnow()
        audit(session, user.username, f"machine.{action}", machine_id, role=user.role, reason=body.reason)
        bus.log(session, "AG-06", f"master-{secrets.token_hex(4)}", "machine", f"{machine_id} {action}d by {who(user)}: "
                f"{body.reason}. {'History is kept; AG-06 stops monitoring it.' if action == 'deactivate' else 'AG-06 monitors it again.'}")
        return machine_master_dict(session, machine)


# ---------------------------------------------------------------------------- thresholds
class RiskLevels(BaseModel):
    model_config = ConfigDict(extra="forbid")
    medium: float = Field(ge=1, le=100)
    high: float = Field(ge=1, le=100)
    critical: float = Field(ge=1, le=100)

    @model_validator(mode="after")
    def ascending(self):
        if not self.medium < self.high < self.critical:
            raise ValueError("risk levels must rise: medium < high < critical")
        return self


class ThresholdsIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    sensor_limits: dict[Literal[SENSOR_TAGS], Limit] = Field(default_factory=dict)
    rules: dict[str, float | None] = Field(default_factory=dict)       # None = use the plant-wide setting
    risk_levels: RiskLevels | None = None                             # None = use the plant-wide levels
    reason: str = Field(min_length=3, max_length=500)


def threshold_view(session, hub, machine):
    effective = {}
    for key, (kind, lo, hi, label) in RULE_SPECS.items():
        own = (machine.rules or {}).get(key)
        spec = RULE_DEFAULTS.get(key)
        plant = config(session, spec[0], spec[1](hub.settings)) if spec else None
        effective[key] = {"label": label, "machine": own, "plant_default": plant,
                          "in_use": own if own is not None else plant,
                          "source": "machine" if own is not None else "plant-wide" if plant is not None else "off"}
    levels = (machine.rules or {}).get("risk_levels")
    history = session.scalars(select(ThresholdChange).where(ThresholdChange.machine_id == machine.id)
                              .order_by(ThresholdChange.id.desc()).limit(50)).all()
    return {"machine_id": machine.id, "name": machine.name, "sensors": machine.sensors, "sensor_limits": machine.thresholds,
            "rules": effective, "risk_levels": {"machine": levels,
                                                "plant_default": config(session, "risk_levels", RULE_DEFAULTS["risk_levels"][1](hub.settings))},
            "units": {t: SENSOR_UNITS[t] for t in machine.sensors},
            "history": [to_dict(h) for h in history]}


@router.get("/machines/{machine_id}/thresholds")
def get_thresholds(machine_id: str, request: Request, user=Depends(need("view"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        return threshold_view(session, hub, machine)


@router.put("/machines/{machine_id}/thresholds")
def set_thresholds(machine_id: str, body: ThresholdsIn, request: Request, user=Depends(need("threshold.edit"))):
    hub = hub_of(request)
    unknown = sorted(set(body.rules) - set(RULE_SPECS))
    if unknown:
        raise HTTPException(422, f"Unknown threshold(s): {', '.join(unknown)}")
    rules = {}
    for key, value in body.rules.items():
        if value is None:
            continue
        kind, lo, hi, label = RULE_SPECS[key]
        if not lo <= value <= hi:
            raise HTTPException(422, f"{label} must be between {lo} and {hi}")
        rules[key] = kind(value)
    with hub.db.session() as session:
        machine = session.get(Machine, machine_id)
        if not machine:
            raise HTTPException(404, "Machine not found")
        not_configured = sorted(set(body.sensor_limits) - set(machine.sensors))
        if not_configured:
            raise HTTPException(422, f"Sensor threshold(s) for {', '.join(not_configured)} cannot be set: the sensor is not "
                                     f"configured on {machine_id}")
        limits = {t: {k: v for k, v in l.model_dump().items() if v is not None} for t, l in body.sensor_limits.items()}
        if body.risk_levels:
            rules["risk_levels"] = body.risk_levels.model_dump()
        changes = {}
        for tag in sorted(set(limits) | set(machine.thresholds or {})):
            old, new = (machine.thresholds or {}).get(tag), limits.get(tag)
            if old != new:
                changes[f"sensor.{tag}"] = {"old": old, "new": new}
        for key in sorted(set(rules) | set(machine.rules or {})):
            old, new = (machine.rules or {}).get(key), rules.get(key)
            if old != new:
                changes[key] = {"old": old, "new": new}
        if changes:
            machine.thresholds, machine.rules, machine.updated_at = limits, rules, utcnow()
            session.add(ThresholdChange(machine_id=machine_id, changed_by=user.username, role=user.role, reason=body.reason,
                                        changes=changes))
            audit(session, user.username, "threshold.update", machine_id, role=user.role, reason=body.reason, changes=changes)
            notify_new(session, f"Thresholds changed: {machine_id}", f"{who(user)} changed {', '.join(changes)} for {machine_id}. "
                       f"Reason: {body.reason}", kind="thresholds", ref=f"{machine_id}:{utcnow().timestamp():.0f}")
            bus.log(session, "AG-06", f"threshold-{secrets.token_hex(4)}", "settings", f"Thresholds for {machine_id} changed by "
                    f"{who(user)} ({', '.join(changes)}); AG-06 uses them from its next evaluation", machine_id=machine_id)
            session.flush()
        return {**threshold_view(session, hub, machine), "changed": sorted(changes)}


# ---------------------------------------------------------------------------- machine readings
class ReadingFields(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str = Field(min_length=1, max_length=64)
    observed_at: datetime
    shift: Literal[SHIFTS] | None = None
    state: Literal[STATES] | None = None
    cycle_time_s: float | None = Field(default=None, gt=0, le=86400, allow_inf_nan=False)
    operating_minutes: float | None = Field(default=None, ge=0, le=1440, allow_inf_nan=False)
    downtime_minutes: float | None = Field(default=None, ge=0, le=1440, allow_inf_nan=False)
    stoppage_count: int | None = Field(default=None, ge=0, le=1000)
    temperature: float | None = Field(default=None, ge=-50, le=2000, allow_inf_nan=False)
    vibration: float | None = Field(default=None, ge=0, le=500, allow_inf_nan=False)
    current: float | None = Field(default=None, ge=0, le=10000, allow_inf_nan=False)
    observations: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def something_measured(self):
        if not any([self.state, self.cycle_time_s, self.operating_minutes is not None, self.downtime_minutes is not None,
                    self.stoppage_count is not None, *(getattr(self, t) is not None for t in READING_SENSORS)]):
            raise ValueError("enter at least one value: state, cycle time, operating or downtime duration, stoppages or a "
                             "sensor value")
        if (self.operating_minutes or 0) + (self.downtime_minutes or 0) > 1440:
            raise ValueError("operating plus downtime duration cannot exceed 24 hours")
        return self


class ReadingIn(ReadingFields):
    operator: str = Field(min_length=2, max_length=160)
    measurement_source: Literal[MEASUREMENT_SOURCES]


class ImportRow(ReadingFields):
    operator: str | None = Field(default=None, max_length=160)
    measurement_source: str | None = Field(default=None, max_length=60)


def utilisation(fields):
    total = (fields.operating_minutes or 0) + (fields.downtime_minutes or 0)
    if fields.operating_minutes is None or fields.downtime_minutes is None or total <= 0:
        return None
    return round(100 * fields.operating_minutes / total, 1)


def check_reading(session, fields, at):
    machine = active_machine(session, fields.machine_id)
    for tag in READING_SENSORS:
        if getattr(fields, tag) is not None and tag not in machine.sensors:
            raise HTTPException(422, f"{tag} is not a configured sensor tag on {machine.id}; add it to the machine master to "
                                     "record it (no value is stored for sensors the machine does not have)")
    if session.scalar(select(MachineReading.id).where(MachineReading.machine_id == machine.id,
                                                      MachineReading.observed_at == at)):
        raise HTTPException(409, f"A reading for {machine.id} at this time already exists")
    return machine


def new_reading(fields, at, user, data_source, import_id=None, operator=None, measurement_source=None):
    return MachineReading(
        machine_id=fields.machine_id, observed_at=at, shift=fields.shift or shift_of(at), state=fields.state,
        cycle_time_s=fields.cycle_time_s, operating_minutes=fields.operating_minutes, downtime_minutes=fields.downtime_minutes,
        stoppage_count=fields.stoppage_count, temperature=fields.temperature, vibration=fields.vibration,
        current=fields.current, utilisation_pct=utilisation(fields), operator=operator, observations=fields.observations,
        measurement_source=measurement_source, data_source=data_source, import_id=import_id, entered_by=user.username,
        status="Received")


def reading_dict(row):
    return {**to_dict(row), "data_source_label": row.data_source}


@router.post("/manual/readings", status_code=201)
def record_reading(body: ReadingIn, request: Request, user=Depends(need("data.manual"))):
    hub = hub_of(request)
    at = past(body.observed_at, "Reading time", 7)
    with hub.db.session() as session:
        machine = check_reading(session, body, at)
        row = new_reading(body, at, user, "Manual", operator=body.operator, measurement_source=body.measurement_source)
        session.add(row)
        session.flush()
        publish_record(session, "machine.reading.recorded", row.id, machine.id, {"reading_id": row.id})
        audit(session, user.username, "manual.reading", machine.id, role=user.role, reading_id=row.id,
              entry=body.model_dump(mode="json", exclude_none=True))
        values = ", ".join(f"{k.replace('_', ' ')} {v}" for k, v in body.model_dump(exclude_none=True).items()
                           if k not in {"machine_id", "observed_at", "operator", "measurement_source", "remarks"}
                           and not isinstance(v, (dict, list)))
        notify_new(session, f"New reading: {machine.id}", f"Manual reading for {machine.id} by {who(user)}: {values or 'see the hub'}. "
                   "AG-06 checks it against the thresholds; a breach raises a separate alert.", kind="reading", ref=row.id)
        result = reading_dict(row)
    bus.wake("AG-06")
    note = "" if fed_by_people(machine) or not body.state else \
        f" {machine.id} gets its state from {machine.data_source}, so the state is kept as history only."
    return {"reading": result, "message": f"Reading saved for {machine.id}. AG-06 is checking it now.{note}"}


@router.get("/manual/readings")
def list_readings(request: Request, machine: str | None = None, source: Literal["Manual", "Imported"] | None = None,
                  status: str | None = None, q: str | None = Query(None, max_length=80),
                  limit: int = Query(100, ge=1, le=1000), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(MachineReading)
        if machine:
            query = query.where(MachineReading.machine_id == machine)
        if source:
            query = query.where(MachineReading.data_source == source)
        if status:
            query = query.where(MachineReading.status == status)
        if q:
            like = f"%{q}%"
            query = query.where((MachineReading.operator.ilike(like)) | (MachineReading.observations.ilike(like))
                                | (MachineReading.machine_id.ilike(like)))
        return [reading_dict(r) for r in session.scalars(query.order_by(MachineReading.observed_at.desc(),
                                                                         MachineReading.id.desc()).limit(limit)).all()]


@router.get("/manual/readings/{reading_id}")
def get_reading(reading_id: int, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.get(MachineReading, reading_id)
        if row is None:
            raise HTTPException(404, "Reading not found")
        return reading_dict(row)


# ---- CSV / Excel import of historical readings
IMPORT_COLUMNS = ["machine_id", "observed_at", "shift", "state", "cycle_time_s", "operating_minutes", "downtime_minutes",
                  "stoppage_count", "temperature", "vibration", "current", "operator", "observations", "measurement_source"]
ALIASES = {"machine": "machine_id", "machine_no": "machine_id", "reading_time": "observed_at", "timestamp": "observed_at",
           "date_time": "observed_at", "datetime": "observed_at", "time": "observed_at", "cycle_time": "cycle_time_s",
           "operating_duration": "operating_minutes", "downtime_duration": "downtime_minutes", "stoppages": "stoppage_count",
           "operator_name": "operator", "machine_state": "state", "remarks": "observations"}


class ImportIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    filename: str = Field(min_length=1, max_length=200)
    content_base64: str = Field(min_length=4)
    dry_run: bool = True
    timezone_offset_minutes: int = Field(default=0, ge=-840, le=840)    # browser offset for times without a zone


def _rows_from_file(name, data):
    lower = name.lower()
    if lower.endswith((".xlsx", ".xlsm")):
        from openpyxl import load_workbook
        try:
            sheet = load_workbook(io.BytesIO(data), read_only=True, data_only=True).worksheets[0]
        except Exception as exc:  # corrupt or not a workbook
            raise HTTPException(422, f"Could not read the Excel file: {type(exc).__name__}") from None
        values = list(sheet.iter_rows(values_only=True))
        if not values:
            return [], []
        headers = [str(h or "").strip() for h in values[0]]
        return headers, [dict(zip(headers, row)) for row in values[1:] if any(v not in (None, "") for v in row)]
    if lower.endswith((".csv", ".txt")):
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("latin-1")
        reader = csv.DictReader(io.StringIO(text))
        return reader.fieldnames or [], [row for row in reader if any((v or "").strip() for v in row.values() if isinstance(v, str))]
    raise HTTPException(422, "Upload a .csv or .xlsx file (older .xls files: save as .xlsx or CSV first)")


def _normalise(row, offset):
    clean = {}
    for key, value in row.items():
        name = re.sub(r"[^a-z0-9]+", "_", str(key or "").strip().lower()).strip("_")
        name = ALIASES.get(name, name)
        if name not in IMPORT_COLUMNS:
            continue
        if isinstance(value, str):
            value = value.strip()
        if value in ("", None):
            continue
        if name == "observed_at":
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00").replace("/", "-"))
            if parsed.tzinfo is None:          # local plant time from the browser's offset
                parsed = parsed + timedelta(minutes=offset)
            value = parsed.replace(tzinfo=None) if parsed.tzinfo is None else parse_time(parsed)
        elif name in ("state", "shift"):
            value = str(value).upper() if name == "state" else str(value).strip()
            if name == "shift" and value.lower() == "general":
                value = "General"
        elif name == "machine_id":
            value = str(value).strip().upper()
        clean[name] = value
    return clean


@router.post("/manual/readings/import")
def import_readings(body: ImportIn, request: Request, user=Depends(need("data.manual"))):
    hub = hub_of(request)
    try:
        data = base64.b64decode(body.content_base64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(422, "The file content is not valid base64") from None
    if len(data) > MAX_ATTACHMENT:
        raise HTTPException(422, "Files up to 5 MB can be imported; split larger files")
    headers, raw = _rows_from_file(body.filename, data)
    normalised_headers = {ALIASES.get(re.sub(r"[^a-z0-9]+", "_", str(h).strip().lower()).strip("_"),
                                      re.sub(r"[^a-z0-9]+", "_", str(h).strip().lower()).strip("_")) for h in headers}
    missing = [c for c in ("machine_id", "observed_at") if c not in normalised_headers]
    if missing:
        raise HTTPException(422, f"Missing column(s): {', '.join(missing)}. Expected columns: {', '.join(IMPORT_COLUMNS)}")
    if len(raw) > MAX_IMPORT_ROWS:
        raise HTTPException(422, f"At most {MAX_IMPORT_ROWS} rows per file ({len(raw)} given)")
    now = utcnow()
    valid, errors, seen = [], [], set()
    with hub.db.session() as session:
        machines = {m.id: m for m in session.scalars(select(Machine)).all()}
        for number, row in enumerate(raw, start=2):          # row 1 is the header
            try:
                fields = ImportRow(**_normalise(row, body.timezone_offset_minutes))
            except (ValidationError, ValueError) as exc:
                message = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'row'}: {e['msg']}" for e in exc.errors()) \
                    if isinstance(exc, ValidationError) else f"observed_at: {exc}"
                errors.append({"row": number, "error": message})
                continue
            at = parse_time(fields.observed_at)
            machine = machines.get(fields.machine_id)
            problem = None
            if machine is None:
                problem = f"unknown machine {fields.machine_id}"
            elif not machine.active:
                problem = f"{fields.machine_id} is deactivated"
            elif at > now + timedelta(minutes=5):
                problem = "time is in the future"
            elif at < now - timedelta(days=365):
                problem = "time is more than 365 days ago"
            elif any(getattr(fields, t) is not None and t not in machine.sensors for t in READING_SENSORS):
                problem = "value for a sensor that is not configured on the machine: " + ", ".join(
                    t for t in READING_SENSORS if getattr(fields, t) is not None and t not in machine.sensors)
            elif (fields.machine_id, at) in seen:
                problem = "duplicate of an earlier row in this file"
            if problem:
                errors.append({"row": number, "error": problem})
                continue
            seen.add((fields.machine_id, at))
            valid.append((number, fields, at))
        existing = {(m, t) for m, t in session.execute(select(MachineReading.machine_id, MachineReading.observed_at).where(
            MachineReading.machine_id.in_({f.machine_id for _, f, _ in valid}))).all()} if valid else set()
        fresh = [(n, f, at) for n, f, at in valid if (f.machine_id, at) not in existing]
        skipped = len(valid) - len(fresh)
        summary = {"filename": body.filename, "rows_total": len(raw), "rows_valid": len(fresh), "rows_skipped_existing": skipped,
                   "errors": errors[:200], "error_count": len(errors),
                   "machines": sorted({f.machine_id for _, f, _ in fresh}),
                   "preview": [{"row": n, **f.model_dump(mode="json", exclude_none=True), "observed_at": iso(at),
                                "utilisation_pct": utilisation(f)} for n, f, at in fresh[:20]]}
        if body.dry_run:
            return {**summary, "dry_run": True}
        if errors:
            raise HTTPException(422, f"{len(errors)} row(s) have errors (first: row {errors[0]['row']} - {errors[0]['error']}). "
                                     "Fix the file and import again; nothing was stored.")
        if not fresh:
            raise HTTPException(422, "No new readings in the file (all rows already exist)")
        batch = ReadingImport(filename=body.filename[:200], file_type=body.filename.rsplit(".", 1)[-1].lower()[:10],
                              rows_total=len(raw), rows_stored=len(fresh), rows_skipped=skipped,
                              machines=summary["machines"], imported_by=user.username)
        session.add(batch)
        session.flush()
        for _, fields, at in fresh:
            session.add(new_reading(fields, at, user, "Imported", import_id=batch.id, operator=fields.operator,
                                    measurement_source=fields.measurement_source or "Imported file"))
        session.flush()
        publish_record(session, "machine.readings.imported", batch.id, None, {"import_id": batch.id})
        audit(session, user.username, "manual.reading_import", ", ".join(summary["machines"])[:160], role=user.role,
              import_id=batch.id, filename=body.filename, rows=len(fresh), skipped=skipped)
        notify_new(session, f"Machine data imported: {len(fresh)} reading(s)", f"{who(user)} imported {len(fresh)} reading(s) "
                   f"from {body.filename} for {', '.join(summary['machines'])[:300]}. AG-06 checks them against the thresholds.",
                   kind="import", ref=batch.id)
        result = {**summary, "dry_run": False, "import_id": batch.id}
    bus.wake("AG-06")
    return {**result, "message": f"Imported {len(fresh)} reading(s) from {body.filename}. AG-06 is processing them; "
                                 "readings older than 24 h are kept as history without live alerts."}


@router.get("/manual/imports")
def list_imports(request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(r) for r in session.scalars(select(ReadingImport).order_by(ReadingImport.id.desc()).limit(50)).all()]


# ---------------------------------------------------------------------------- breakdown reports
class BreakdownIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str = Field(min_length=1, max_length=64)
    occurred_at: datetime
    breakdown_type: Literal[BREAKDOWN_TYPES]
    failure_code: str | None = Field(default=None, pattern=CODE)
    description: str = Field(min_length=10, max_length=4000)
    machine_condition: Literal[CONDITIONS]
    symptoms: list[Literal[SYMPTOMS]] = Field(default_factory=list, max_length=len(SYMPTOMS))
    production_interrupted: bool
    work_order_id: str | None = Field(default=None, pattern=CODE)
    priority_recommendation: Literal[PRIORITIES]
    reported_by: str = Field(min_length=2, max_length=160)
    attachments: list[AttachmentIn] = Field(default_factory=list, max_length=5)


def breakdown_dict(row, files=()):
    return {**to_dict(row), "attachments": list(files), "data_source_label": "Manual"}


@router.post("/maintenance/breakdowns", status_code=201)
def report_breakdown(body: BreakdownIn, request: Request, user=Depends(need("breakdown.report"))):
    hub = hub_of(request)
    at = past(body.occurred_at, "Breakdown time", 30)
    with hub.db.session() as session:
        machine = active_machine(session, body.machine_id)
        row = BreakdownReport(
            report_no=next_no(session, BreakdownReport, BreakdownReport.id, "BR"), machine_id=machine.id, occurred_at=at,
            breakdown_type=body.breakdown_type, failure_code=body.failure_code, description=body.description,
            machine_condition=body.machine_condition, symptoms=list(dict.fromkeys(body.symptoms)),
            production_interrupted=body.production_interrupted, work_order_id=body.work_order_id,
            priority_recommended=body.priority_recommendation, reported_by=body.reported_by, entered_by=user.username)
        session.add(row)
        session.flush()
        files = store_attachments(session, "breakdown", row.id, body.attachments, user)
        publish_record(session, "machine.breakdown.reported", row.id, machine.id, {"report_id": row.id})
        audit(session, user.username, "breakdown.report", machine.id, role=user.role, report_no=row.report_no,
              entry=body.model_dump(mode="json", exclude={"attachments"}, exclude_none=True), attachments=files)
        notify_new(session, f"Machine down / breakdown reported: {machine.id} ({row.report_no})",
                   f"{body.breakdown_type} on {machine.id}, reported by {body.reported_by}. Condition: {body.machine_condition}. "
                   f"Production interrupted: {'yes' if body.production_interrupted else 'no'}. {body.description} "
                   "AG-06 is drafting a ticket for supervisor review.", kind="breakdown", ref=row.report_no,
                   severity="critical" if body.production_interrupted else "warning",
                   recipients=("Maintenance", "Production", "Master"))
        result = breakdown_dict(row, files)
    bus.wake("AG-06")
    return {"report": result, "message": f"Breakdown {result['report_no']} saved. AG-06 is analysing it: history, recurring "
                                         "patterns, duplicates, potential causes, ticket draft and notifications."}


@router.get("/maintenance/breakdowns")
def list_breakdowns(request: Request, machine: str | None = None, status: str | None = None,
                    q: str | None = Query(None, max_length=80), limit: int = Query(100, ge=1, le=500),
                    user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(BreakdownReport)
        if machine:
            query = query.where(BreakdownReport.machine_id == machine)
        if status:
            query = query.where(BreakdownReport.status == status)
        if q:
            like = f"%{q}%"
            query = query.where(BreakdownReport.description.ilike(like) | BreakdownReport.report_no.ilike(like)
                                | BreakdownReport.failure_code.ilike(like) | BreakdownReport.reported_by.ilike(like))
        rows = session.scalars(query.order_by(BreakdownReport.id.desc()).limit(limit)).all()
        files = attachments_of(session, "breakdown", [r.id for r in rows])
        return [breakdown_dict(r, files.get(r.id, [])) for r in rows]


@router.get("/maintenance/breakdowns/{report_no}")
def get_breakdown(report_no: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.scalars(select(BreakdownReport).where(BreakdownReport.report_no == report_no)).first()
        if row is None:
            raise HTTPException(404, "Breakdown report not found")
        return breakdown_dict(row, attachments_of(session, "breakdown", [row.id]).get(row.id, []))


# ---------------------------------------------------------------------------- repair progress
class SparePart(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    part: str = Field(min_length=1, max_length=120)
    qty: float = Field(default=1, gt=0, le=10000)
    part_no: str | None = Field(default=None, max_length=60)


class RepairUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    status: Literal[REPAIR_STATUSES]
    inspection_findings: str | None = Field(default=None, max_length=4000)
    verified_cause: str | None = Field(default=None, max_length=2000)
    repair_action: str | None = Field(default=None, max_length=4000)
    spare_parts: list[SparePart] = Field(default_factory=list, max_length=30)
    technician: str | None = Field(default=None, max_length=160)
    repair_started_at: datetime | None = None
    estimated_completion_at: datetime | None = None
    actual_completion_at: datetime | None = None
    remarks: str | None = Field(default=None, max_length=4000)
    attachments: list[AttachmentIn] = Field(default_factory=list, max_length=5)

    @model_validator(mode="after")
    def consistent(self):
        if not any([self.inspection_findings, self.verified_cause, self.repair_action, self.spare_parts, self.remarks]):
            raise ValueError("describe the progress: findings, action, parts or remarks")
        if self.status == "Awaiting Spare Parts" and not self.spare_parts:
            raise ValueError("list the spare parts the repair is waiting for")
        if self.status in ("Repair Completed", "Verification Pending") and not (self.actual_completion_at and self.repair_action):
            raise ValueError("a completed repair needs the repair action performed and the actual completion time")
        start, end = parse_time(self.repair_started_at), parse_time(self.actual_completion_at)
        if start and end and end < start:
            raise ValueError("actual completion cannot be before the repair start")
        estimate = parse_time(self.estimated_completion_at)
        if start and estimate and estimate < start:
            raise ValueError("estimated completion cannot be before the repair start")
        return self


@router.post("/maintenance/tickets/{ticket_no}/repair-updates", status_code=201)
def add_repair_update(ticket_no: str, body: RepairUpdateIn, request: Request, user=Depends(need("ticket.progress"))):
    hub = hub_of(request)
    for field in ("repair_started_at", "actual_completion_at"):
        if getattr(body, field):
            past(getattr(body, field), field.replace("_", " ").capitalize(), 90)
    with hub.db.session() as session:
        ticket = get_ticket(session, ticket_no)
        if ticket.status not in OPEN_WORK:
            raise HTTPException(409, f"Repair progress can be recorded only after supervisor approval and before closure "
                                     f"(ticket is {ticket.status})")
        if config(session, "cmms_sync_enabled", False) and ticket.cmms_ref:
            raise HTTPException(409, f"{ticket_no} is synchronised from CMMS ({ticket.cmms_ref}); repair progress comes from "
                                     "CMMS, so it is not entered twice")
        previous = ticket.status
        row = RepairUpdate(ticket_id=ticket.id, status=body.status, inspection_findings=body.inspection_findings,
                           verified_cause=body.verified_cause, repair_action=body.repair_action,
                           spare_parts=[p.model_dump(exclude_none=True) for p in body.spare_parts], technician=body.technician,
                           repair_started_at=parse_time(body.repair_started_at),
                           estimated_completion_at=parse_time(body.estimated_completion_at),
                           actual_completion_at=parse_time(body.actual_completion_at), remarks=body.remarks,
                           source="Manual", entered_by=user.username)
        session.add(row)
        session.flush()
        files = store_attachments(session, "repair", row.id, body.attachments, user)
        ticket.status = body.status
        summary = "; ".join(x for x in (body.repair_action, body.inspection_findings, body.remarks) if x)[:300]
        ticket.repair_progress = list(ticket.repair_progress) + [{"at": iso(utcnow()), "by": user.username,
                                                                  "note": f"{body.status}: {summary}"}]
        publish_record(session, "maintenance.repair.updated", row.id, ticket.machine_id, {"update_id": row.id,
                                                                                          "ticket_no": ticket_no})
        audit(session, user.username, "repair.update", ticket_no, role=user.role, machine=ticket.machine_id, previous=previous, status=body.status,
              update_id=row.id, attachments=files)
        result = {**to_dict(row), "attachments": files, "ticket_status": ticket.status}
    bus.wake("AG-06")
    return result


@router.get("/maintenance/tickets/{ticket_no}/repair-updates")
def list_repair_updates(ticket_no: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        ticket = get_ticket(session, ticket_no)
        rows = session.scalars(select(RepairUpdate).where(RepairUpdate.ticket_id == ticket.id).order_by(RepairUpdate.id)).all()
        files = attachments_of(session, "repair", [r.id for r in rows])
        return {"ticket_no": ticket_no, "status": ticket.status, "cmms_ref": ticket.cmms_ref,
                "cmms_sync_enabled": bool(config(session, "cmms_sync_enabled", False)),
                "updates": [{**to_dict(r), "attachments": files.get(r.id, [])} for r in rows]}


# ---------------------------------------------------------------------------- maintenance activities
class ChecklistItem(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    item: str = Field(min_length=1, max_length=200)
    result: Literal["OK", "Not OK", "N/A"]
    note: str | None = Field(default=None, max_length=500)


class ActivityIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str = Field(min_length=1, max_length=64)
    maintenance_type: Literal[MAINTENANCE_TYPES]
    scheduled_date: date | None = None
    actual_date: date
    checklist: list[ChecklistItem] = Field(default_factory=list, max_length=60)
    components_inspected: list[str] = Field(default_factory=list, max_length=60)
    components_replaced: list[SparePart] = Field(default_factory=list, max_length=60)
    lubrication: str | None = Field(default=None, max_length=2000)
    observed_abnormalities: str | None = Field(default=None, max_length=4000)
    engineer: str = Field(min_length=2, max_length=160)
    next_recommended_date: date | None = None
    remarks: str | None = Field(default=None, max_length=4000)
    pm_id: int | None = None
    attachments: list[AttachmentIn] = Field(default_factory=list, max_length=5)

    @model_validator(mode="after")
    def dates(self):
        today = utcnow().date()
        if self.actual_date > today:
            raise ValueError("the actual maintenance date cannot be in the future")
        if self.actual_date < today - timedelta(days=365):
            raise ValueError("the actual maintenance date is more than a year ago")
        if self.next_recommended_date and self.next_recommended_date <= self.actual_date:
            raise ValueError("the next recommended date must be after the maintenance date")
        self.components_inspected = [c.strip() for c in self.components_inspected if c.strip()]
        return self


@router.post("/maintenance/activities", status_code=201)
def record_activity(body: ActivityIn, request: Request, user=Depends(need("maintenance.record"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        machine = active_machine(session, body.machine_id)
        if body.pm_id is not None:
            pm = session.get(PreventiveMaintenance, body.pm_id)
            if pm is None or pm.machine_id != machine.id:
                raise HTTPException(422, f"Recommendation #{body.pm_id} does not belong to {machine.id}")
        row = MaintenanceActivity(
            activity_no=next_no(session, MaintenanceActivity, MaintenanceActivity.id, "MA"), machine_id=machine.id,
            maintenance_type=body.maintenance_type, scheduled_date=as_datetime(body.scheduled_date) if body.scheduled_date else None,
            actual_date=as_datetime(body.actual_date), checklist=[c.model_dump(exclude_none=True) for c in body.checklist],
            components_inspected=body.components_inspected,
            components_replaced=[p.model_dump(exclude_none=True) for p in body.components_replaced],
            lubrication=body.lubrication, observed_abnormalities=body.observed_abnormalities, engineer=body.engineer,
            next_recommended_date=as_datetime(body.next_recommended_date) if body.next_recommended_date else None,
            remarks=body.remarks, pm_id=body.pm_id, entered_by=user.username)
        session.add(row)
        session.flush()
        files = store_attachments(session, "maintenance", row.id, body.attachments, user)
        publish_record(session, "maintenance.activity.recorded", row.id, machine.id, {"activity_id": row.id})
        audit(session, user.username, "maintenance.activity", machine.id, role=user.role, activity_no=row.activity_no,
              type=body.maintenance_type, attachments=files)
        notify_new(session, f"Maintenance recorded: {machine.id} ({row.activity_no})",
                   f"{body.maintenance_type} maintenance on {machine.id} by {body.engineer}." +
                   (f" Observed: {body.observed_abnormalities}" if body.observed_abnormalities else "") +
                   (f" Next recommended: {body.next_recommended_date}." if body.next_recommended_date else ""),
                   kind="maintenance", ref=row.activity_no)
        result = {**to_dict(row), "attachments": files, "data_source_label": "Manual"}
    bus.wake("AG-06")
    return {"activity": result, "message": f"{result['activity_no']} saved. AG-06 is analysing it and will recommend future "
                                           "preventive maintenance for supervisor approval."}


@router.get("/maintenance/activities")
def list_activities(request: Request, machine: str | None = None, q: str | None = Query(None, max_length=80),
                    limit: int = Query(100, ge=1, le=500), user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(MaintenanceActivity)
        if machine:
            query = query.where(MaintenanceActivity.machine_id == machine)
        if q:
            like = f"%{q}%"
            query = query.where(MaintenanceActivity.activity_no.ilike(like) | MaintenanceActivity.engineer.ilike(like)
                                | MaintenanceActivity.remarks.ilike(like) | MaintenanceActivity.maintenance_type.ilike(like))
        rows = session.scalars(query.order_by(MaintenanceActivity.actual_date.desc(), MaintenanceActivity.id.desc()).limit(limit)).all()
        files = attachments_of(session, "maintenance", [r.id for r in rows])
        return [{**to_dict(r), "attachments": files.get(r.id, []), "data_source_label": "Manual"} for r in rows]


@router.get("/maintenance/activities/{activity_no}")
def get_activity(activity_no: str, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        row = session.scalars(select(MaintenanceActivity).where(MaintenanceActivity.activity_no == activity_no)).first()
        if row is None:
            raise HTTPException(404, "Maintenance record not found")
        files = attachments_of(session, "maintenance", [row.id]).get(row.id, [])
        return {**to_dict(row), "attachments": files, "data_source_label": "Manual"}


# ---------------------------------------------------------------------------- alert review (human feedback)
class AlertReviewIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    verdict: Literal[tuple(VERDICTS)]
    findings: str = Field(min_length=5, max_length=4000)
    actual_cause: str | None = Field(default=None, max_length=2000)
    recommended_action: str | None = Field(default=None, max_length=2000)
    remarks: str | None = Field(default=None, max_length=2000)


@router.post("/maintenance/abnormalities/{abnormality_id}/review", status_code=201)
def review_alert(abnormality_id: int, body: AlertReviewIn, request: Request, user=Depends(need("alert.review"))):
    with hub_of(request).db.session() as session:
        row = session.get(MachineAbnormality, abnormality_id)
        if row is None:
            raise HTTPException(404, "Abnormality not found")
        review = AlertReview(abnormality_id=row.id, verdict=body.verdict, findings=body.findings,
                             actual_cause=body.actual_cause if body.verdict == "true_alert" else None,
                             recommended_action=body.recommended_action, remarks=body.remarks, reviewed_by=user.username)
        session.add(review)
        previous = row.review_verdict
        row.review_verdict, row.reviewed_by, row.reviewed_at = body.verdict, user.username, utcnow()
        if body.verdict == "false_alarm" and row.status == "Open":
            row.status = "Dismissed"
        elif body.verdict != "false_alarm" and row.status == "Dismissed":
            row.status = "Open"
        session.flush()
        bus.publish(session, "maintenance.alert.reviewed", "HUB", dedupe_key=f"alert-review:{review.id}",
                    correlation_id=row.correlation_id, machine_id=row.machine_id,
                    payload={"abnormality_id": row.id, "verdict": body.verdict, "reviewed_by": user.username})
        audit(session, user.username, "alert.review", str(row.id), role=user.role, machine=row.machine_id,
              verdict=body.verdict, previous=previous)
        notify_new(session, f"Alert reviewed: {row.machine_id} – {VERDICTS[body.verdict]}",
                   f"{who(user)} reviewed alert #{row.id} on {row.machine_id} ({row.summary[:200]}) as {VERDICTS[body.verdict].lower()}."
                   + (f" Findings: {body.findings}" if body.findings else ""), kind="alert-review", ref=review.id)
        bus.log(session, "AG-06", f"review-{secrets.token_hex(4)}", "feedback", f"{who(user)} reviewed alert #{row.id} on "
                f"{row.machine_id} as {VERDICTS[body.verdict].lower()}; thresholds are not changed automatically",
                machine_id=row.machine_id)
        return {**to_dict(row), "review": to_dict(review),
                "note": "Feedback recorded for alert performance. Thresholds change only when an authorised user edits them."}


@router.get("/maintenance/abnormalities/{abnormality_id}/reviews")
def alert_reviews(abnormality_id: int, request: Request, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        return [to_dict(r) for r in session.scalars(select(AlertReview).where(AlertReview.abnormality_id == abnormality_id)
                                                     .order_by(AlertReview.id.desc())).all()]


@router.get("/maintenance/alert-performance")
def alert_performance(request: Request, months: int = Query(6, ge=1, le=24), user=Depends(need("view"))):
    now = utcnow()
    start = (now.replace(day=1, hour=0, minute=0, second=0, microsecond=0) - timedelta(days=31 * (months - 1))).replace(day=1)
    with hub_of(request).db.session(readonly=True) as session:
        alerts = session.scalars(select(MachineAbnormality).where(MachineAbnormality.detected_at >= start)).all()
        verdicts = {a.id: a.review_verdict for a in alerts if a.review_verdict}
        def rates(items):
            true_ = sum(verdicts.get(a.id) == "true_alert" for a in items)
            false_ = sum(verdicts.get(a.id) == "false_alarm" for a in items)
            pending = sum(verdicts.get(a.id) == "investigate" for a in items)
            decided = true_ + false_
            return {"alerts": len(items), "reviewed": true_ + false_ + pending, "true_alerts": true_, "false_alarms": false_,
                    "investigating": pending, "unreviewed": len(items) - true_ - false_ - pending,
                    "precision_pct": round(100 * true_ / decided, 1) if decided else None,
                    "false_alarm_rate_pct": round(100 * false_ / decided, 1) if decided else None}
        monthly = []
        cursor = start
        while cursor <= now:
            following = (cursor + timedelta(days=32)).replace(day=1)
            monthly.append({"month": f"{cursor:%Y-%m}", **rates([a for a in alerts if cursor <= a.detected_at < following])})
            cursor = following
        by_type = {kind: rates([a for a in alerts if a.abnormality_type == kind])
                   for kind in sorted({a.abnormality_type for a in alerts})}
        recent = [a for a in alerts if a.detected_at >= now - timedelta(days=30)]
        groups = Counter((a.machine_id, a.abnormality_type) for a in recent)
        recurring = [{"machine_id": m, "type": t, "count": n,
                      "last": iso(max(a.detected_at for a in recent if a.machine_id == m and a.abnormality_type == t))}
                     for (m, t), n in groups.most_common() if n >= 3]
        hints = [f"{kind.replace('_', ' ').title()}: {v['false_alarm_rate_pct']}% false alarms in {v['true_alerts'] + v['false_alarms']} "
                 "reviewed alerts - consider reviewing its thresholds (nothing is changed automatically)"
                 for kind, v in by_type.items() if v["false_alarms"] >= 2 and (v["false_alarm_rate_pct"] or 0) >= 50]
        return {"period_start": iso(start), "overall": rates(alerts), "monthly": monthly, "by_type": by_type,
                "recurring_abnormalities": recurring, "threshold_review_hints": hints}


# ---------------------------------------------------------------------------- return to service
class ReturnRequestIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    machine_id: str = Field(min_length=1, max_length=64)
    ticket_no: str | None = Field(default=None, max_length=40)
    repair_completed: bool
    inspection_results: str = Field(min_length=3, max_length=4000)
    test_run_results: str = Field(min_length=3, max_length=4000)
    safety_verified: bool
    remarks: str | None = Field(default=None, max_length=2000)


class ReturnDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    decision: Literal["approve", "reject"]
    note: str | None = Field(default=None, max_length=2000)


@router.post("/maintenance/return-to-service", status_code=201)
def request_return(body: ReturnRequestIn, request: Request, user=Depends(need("rts.request"))):
    if not body.repair_completed or not body.safety_verified:
        raise HTTPException(422, "A return-to-service request needs the repair completion confirmation and the safety "
                                 "verification; finish those first")
    with hub_of(request).db.session() as session:
        machine = active_machine(session, body.machine_id)
        if body.ticket_no:
            ticket = get_ticket(session, body.ticket_no)
            if ticket.machine_id != machine.id:
                raise HTTPException(422, f"{body.ticket_no} belongs to {ticket.machine_id}, not {machine.id}")
        if session.scalar(select(ReturnToServiceRequest.id).where(ReturnToServiceRequest.machine_id == machine.id,
                                                                  ReturnToServiceRequest.status == "Pending")):
            raise HTTPException(409, f"{machine.id} already has a pending return-to-service request")
        row = ReturnToServiceRequest(request_no=next_no(session, ReturnToServiceRequest, ReturnToServiceRequest.id, "RTS"),
                                     machine_id=machine.id, ticket_no=body.ticket_no, repair_completed=True,
                                     inspection_results=body.inspection_results, test_run_results=body.test_run_results,
                                     safety_verified=True, remarks=body.remarks, requested_by=user.username)
        session.add(row)
        session.flush()
        blocking = [t.ticket_no for t in open_tickets(session, machine.id, blocking_only=True)]
        bus.notify(session, ["Maintenance"], f"Return to service requested: {machine.id}",
                   f"{who(user)} requests {machine.id} back in service ({row.request_no}). A Maintenance Supervisor confirms it"
                   + (f"; open blocking ticket(s) {', '.join(blocking)} must be closed first." if blocking else "."),
                   source="HUB", dedupe_key=f"rts:{row.request_no}", ref_type="machine", ref_id=machine.id)
        audit(session, user.username, "rts.request", machine.id, role=user.role, request_no=row.request_no,
              ticket=body.ticket_no)
        return {**to_dict(row), "blocking_tickets": blocking}


@router.get("/maintenance/return-to-service")
def list_returns(request: Request, status: str | None = None, machine: str | None = None, user=Depends(need("view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(ReturnToServiceRequest)
        if status:
            query = query.where(ReturnToServiceRequest.status == status)
        if machine:
            query = query.where(ReturnToServiceRequest.machine_id == machine)
        rows = session.scalars(query.order_by(ReturnToServiceRequest.id.desc()).limit(100)).all()
        return [{**to_dict(r), "blocking_tickets": [t.ticket_no for t in open_tickets(session, r.machine_id, blocking_only=True)]
                 if r.status == "Pending" else []} for r in rows]


@router.post("/maintenance/return-to-service/{request_no}/decide")
def decide_return(request_no: str, body: ReturnDecision, request: Request, user=Depends(need("machine.availability"))):
    with hub_of(request).db.session() as session:
        row = session.scalars(select(ReturnToServiceRequest).where(ReturnToServiceRequest.request_no == request_no)).first()
        if row is None:
            raise HTTPException(404, "Request not found")
        if row.status != "Pending":
            raise HTTPException(409, f"Request is already {row.status}")
        machine = session.get(Machine, row.machine_id)
        if body.decision == "reject":
            if not body.note:
                raise HTTPException(422, "Give a reason when rejecting")
            row.status, row.decided_by, row.decided_at, row.decision_note = "Rejected", user.username, utcnow(), body.note
            audit(session, user.username, "rts.reject", row.machine_id, role=user.role, request_no=request_no, note=body.note)
            return to_dict(row)
        blocking = open_tickets(session, row.machine_id, blocking_only=True)
        if blocking:
            reason = f"Blocked by open CMMS ticket(s): {', '.join(t.ticket_no for t in blocking)}"
            audit(session, user.username, "machine.return_to_service", row.machine_id, allowed=False, role=user.role,
                  request_no=request_no, reason=reason)
            raise HTTPException(409, f"Cannot return {row.machine_id} to service: {reason}. Close the ticket(s) after "
                                     "verification first.")
        now = utcnow()
        row.status, row.decided_by, row.decided_at, row.decision_note = "Approved", user.username, now, body.note
        applied = []
        if fed_by_people(machine):       # no MES / IoT: the supervisor's confirmation is the state record (IDLE, ready)
            status = session.get(MachineStatus, machine.id)
            if status:
                status.reported_state, status.last_heartbeat = "IDLE", now
                status.source, status.updated_at = f"Return to service - {who(user)}"[:40], now
                applied.append("state IDLE (ready)")
            for record in session.scalars(select(DowntimeRecord).where(DowntimeRecord.machine_id == machine.id,
                                                                       DowntimeRecord.ended_at.is_(None))).all():
                record.ended_at, record.duration_s = now, (now - record.started_at).total_seconds()
                applied.append(f"closed downtime ({record.reason})")
        bus.publish(session, "machine.returned_to_service", "HUB", dedupe_key=f"rts-approved:{request_no}",
                    correlation_id=bus.new_correlation_id(), machine_id=machine.id,
                    payload={"request_no": request_no, "approved_by": user.username, "ticket_no": row.ticket_no})
        bus.notify(session, ["Production", "Master", "Maintenance"], f"{machine.id} returned to service",
                   f"{who(user)} confirmed {machine.id} back in service ({request_no}) after inspection, test run and safety "
                   "verification.", source="HUB", dedupe_key=f"rts-approved:{request_no}", ref_type="machine", ref_id=machine.id)
        audit(session, user.username, "rts.approve", machine.id, role=user.role, request_no=request_no, applied=applied)
        audit(session, user.username, "machine.return_to_service", machine.id, role=user.role, request_no=request_no)
        return {**to_dict(row), "applied": applied,
                "note": "Recorded. For MES / IoT machines the physical state still comes only from MES / IoT (read-only)."}


# ---------------------------------------------------------------------------- tickets: allowed status flow (for the UI)
@router.get("/maintenance/ticket-statuses")
def ticket_statuses(request: Request, user=Depends(need("view"))):
    return {"statuses": TICKET_STATUSES, "review": ["Draft", "Pending Review"], "repair": list(REPAIR_STATUSES),
            "closed": sorted(CLOSED_TICKET),
            "rules": ["AG-06 drafts tickets (Draft, then Pending Review once its analysis is done)",
                      "Only a Maintenance Supervisor approves, rejects or closes a ticket",
                      "Engineers record In Progress, Awaiting Spare Parts, Repair Completed and Verification Pending",
                      "A machine returns to service only by supervisor confirmation and never while a blocking ticket is open"]}
