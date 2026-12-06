"""Relational schema for the Manufacturing AI Intelligence Hub (shared, AG-07, AG-06, multi-agent)."""
from datetime import datetime

from sqlalchemy import (
    JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, Text, UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from services.db import Base, utcnow

ID = String(64)


def created():
    return mapped_column(DateTime, default=utcnow, nullable=False)


# --------------------------------------------------------------------------- shared
class Department(Base):
    __tablename__ = "departments"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    name: Mapped[str] = mapped_column(String(120), unique=True)


class Role(Base):
    __tablename__ = "roles"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    name: Mapped[str] = mapped_column(String(120), unique=True)
    permissions: Mapped[list] = mapped_column(JSON, default=list)


class User(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(80), unique=True)
    full_name: Mapped[str] = mapped_column(String(160))
    role_id: Mapped[str] = mapped_column(ForeignKey("roles.id"))
    department_id: Mapped[str | None] = mapped_column(ForeignKey("departments.id"), nullable=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    is_demo: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = created()


class Machine(Base):
    __tablename__ = "machines"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    machine_type: Mapped[str] = mapped_column(String(60))
    process: Mapped[str] = mapped_column(String(60))           # casting, machining, assembly, ...
    line: Mapped[str] = mapped_column(String(60))
    critical: Mapped[bool] = mapped_column(Boolean, default=False)       # safety critical
    sole_constraint: Mapped[bool] = mapped_column(Boolean, default=False)
    standard_cycle_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    sensors: Mapped[list] = mapped_column(JSON, default=list)            # tags that physically exist
    thresholds: Mapped[dict] = mapped_column(JSON, default=dict)         # approved machine-specific limits
    pm_interval_hours: Mapped[float | None] = mapped_column(Float, nullable=True)
    hours_at_last_pm: Mapped[float] = mapped_column(Float, default=0)
    next_inspection_due: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    # MES / IoT feed the state automatically; Manual / CSV machines get state and readings from people (hub forms, imports)
    data_source: Mapped[str] = mapped_column(String(20), default="MES")
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    plant: Mapped[str | None] = mapped_column(String(80), nullable=True)
    location: Mapped[str | None] = mapped_column(String(120), nullable=True)
    manufacturer: Mapped[str | None] = mapped_column(String(120), nullable=True)
    model_number: Mapped[str | None] = mapped_column(String(80), nullable=True)
    installed_on: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    planned_hours_per_day: Mapped[float | None] = mapped_column(Float, nullable=True)
    criticality: Mapped[str] = mapped_column(String(10), default="Medium")         # Low / Medium / High
    last_maintenance_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    # machine-specific AG-06 rule thresholds (missing key -> plant-wide setting); sensor limits stay in `thresholds`
    rules: Mapped[dict] = mapped_column(JSON, default=dict)
    active: Mapped[bool] = mapped_column(Boolean, default=True)                   # deactivated machines keep their history
    deactivated_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class Product(Base):
    __tablename__ = "products"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    route: Mapped[list] = mapped_column(JSON, default=list)        # ordered processes
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class WorkOrder(Base):
    __tablename__ = "work_orders"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    product_id: Mapped[str] = mapped_column(ForeignKey("products.id"))
    machine_id: Mapped[str | None] = mapped_column(ForeignKey("machines.id"), nullable=True)
    quantity: Mapped[int] = mapped_column(Integer)
    due_date: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    customer_order: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(80), default="released")
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class Batch(Base):
    __tablename__ = "batches"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    product_id: Mapped[str] = mapped_column(ForeignKey("products.id"))
    machine_id: Mapped[str | None] = mapped_column(ForeignKey("machines.id"), nullable=True)
    upstream_machine_id: Mapped[str | None] = mapped_column(ForeignKey("machines.id"), nullable=True)
    work_order_id: Mapped[str | None] = mapped_column(ForeignKey("work_orders.id"), nullable=True)
    shift: Mapped[str | None] = mapped_column(String(10), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    final_inspection: Mapped[str | None] = mapped_column(String(20), nullable=True)   # pass/fail/pending/None
    clearance_confirmed: Mapped[bool] = mapped_column(Boolean, default=False)
    qms_observed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


# --------------------------------------------------------------------------- AG-07 quality
class Inspection(Base):
    __tablename__ = "inspections"
    __table_args__ = (Index("ix_insp_product_stage_time", "product_id", "stage", "inspected_at"),
                      Index("ix_insp_machine_time", "machine_id", "inspected_at"))
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    lot_id: Mapped[str] = mapped_column(String(120), unique=True)
    batch_id: Mapped[str] = mapped_column(String(120), index=True)
    product_id: Mapped[str] = mapped_column(String(120))
    machine_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    shift: Mapped[str | None] = mapped_column(String(10), nullable=True)
    stage: Mapped[str | None] = mapped_column(String(10), nullable=True)
    inspected: Mapped[int] = mapped_column(Integer)
    rejected: Mapped[int] = mapped_column(Integer)
    rejection_rate: Mapped[float] = mapped_column(Float)
    baseline_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    classification: Mapped[str | None] = mapped_column(String(60), nullable=True)
    defect_codes: Mapped[list] = mapped_column(JSON, default=list)
    inspected_at: Mapped[datetime] = mapped_column(DateTime)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    source: Mapped[str] = mapped_column(String(60))
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)
    synced_at: Mapped[datetime] = created()


class QualityBaseline(Base):
    __tablename__ = "quality_baselines"
    __table_args__ = (UniqueConstraint("lot_id"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    lot_id: Mapped[str] = mapped_column(String(120))
    product_id: Mapped[str] = mapped_column(String(120))
    stage: Mapped[str | None] = mapped_column(String(10), nullable=True)
    window_days: Mapped[int] = mapped_column(Integer, default=28)
    lots: Mapped[int] = mapped_column(Integer)
    inspected: Mapped[int] = mapped_column(Integer)
    rejected: Mapped[int] = mapped_column(Integer)
    baseline_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    state: Mapped[str] = mapped_column(String(20))      # available / zero / missing
    computed_at: Mapped[datetime] = created()


class RejectionSpike(Base):
    __tablename__ = "rejection_spikes"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    spike_key: Mapped[str] = mapped_column(String(120), unique=True)      # AG-07 lot id
    inspection_id: Mapped[int | None] = mapped_column(ForeignKey("inspections.id"), nullable=True)
    batch_id: Mapped[str] = mapped_column(String(120), index=True)
    product_id: Mapped[str] = mapped_column(String(120))
    machine_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    stage: Mapped[str | None] = mapped_column(String(10), nullable=True)
    rejection_rate: Mapped[float] = mapped_column(Float)
    baseline_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    threshold_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    triggers: Mapped[list] = mapped_column(JSON, default=list)
    defect_codes: Mapped[list] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(80), default="Open")
    ag07_draft_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    correlation_id: Mapped[str] = mapped_column(String(64))
    detected_at: Mapped[datetime] = created()
    inspected_at: Mapped[datetime] = mapped_column(DateTime)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class QualityInvestigation(Base):
    __tablename__ = "quality_investigations"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    spike_id: Mapped[int] = mapped_column(ForeignKey("rejection_spikes.id"), unique=True)
    status: Mapped[str] = mapped_column(String(80), default="Awaiting machine evidence")
    facts: Mapped[list] = mapped_column(JSON, default=list)
    hypotheses: Mapped[list] = mapped_column(JSON, default=list)
    verification: Mapped[list] = mapped_column(JSON, default=list)
    missing_information: Mapped[list] = mapped_column(JSON, default=list)
    machine_evidence: Mapped[dict] = mapped_column(JSON, default=dict)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    engine: Mapped[str | None] = mapped_column(String(80), nullable=True)
    created_at: Mapped[datetime] = created()
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)


class CapaRecord(Base):
    __tablename__ = "capa_records"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    capa_id: Mapped[str] = mapped_column(String(80), unique=True)
    spike_id: Mapped[int | None] = mapped_column(ForeignKey("rejection_spikes.id"), unique=True, nullable=True)
    incident_id: Mapped[int | None] = mapped_column(ForeignKey("correlated_incidents.id"), nullable=True)
    ag07_draft_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    problem: Mapped[str] = mapped_column(Text)
    product_id: Mapped[str] = mapped_column(String(120))
    batch_id: Mapped[str] = mapped_column(String(120))
    rejection_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    baseline_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    evidence: Mapped[list] = mapped_column(JSON, default=list)
    potential_root_causes: Mapped[list] = mapped_column(JSON, default=list)
    containment: Mapped[list] = mapped_column(JSON, default=list)
    corrective_actions: Mapped[list] = mapped_column(JSON, default=list)
    preventive_actions: Mapped[list] = mapped_column(JSON, default=list)
    department: Mapped[str] = mapped_column(String(120))
    proposed_due_date: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    due_date_source: Mapped[str] = mapped_column(String(60), default="Not set - due date comes from QMS")
    verification_plan: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(80), default="Pending Human Review")
    reviewed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    review_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    engine: Mapped[str | None] = mapped_column(String(80), nullable=True)
    created_at: Mapped[datetime] = created()
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class CustomerComplaint(Base):
    __tablename__ = "customer_complaints"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    ticket_id: Mapped[str] = mapped_column(String(80), unique=True)
    channel: Mapped[str] = mapped_column(String(20))
    subject: Mapped[str] = mapped_column(String(240))
    classification: Mapped[str | None] = mapped_column(String(60), nullable=True)
    product_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    batch_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    defect: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(80))
    linked_spike_id: Mapped[int | None] = mapped_column(ForeignKey("rejection_spikes.id"), nullable=True)
    linked_capa_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    linked_incident_id: Mapped[int | None] = mapped_column(ForeignKey("correlated_incidents.id"), nullable=True)
    needs_product_match: Mapped[bool] = mapped_column(Boolean, default=False)
    received_at: Mapped[datetime] = mapped_column(DateTime)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class QualityHold(Base):
    __tablename__ = "quality_holds"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    batch_id: Mapped[str] = mapped_column(String(120), unique=True)
    active: Mapped[bool] = mapped_column(Boolean)
    reason: Mapped[str] = mapped_column(Text)
    source: Mapped[str] = mapped_column(String(60))           # QMS / AP-QHOLD
    observed_at: Mapped[datetime] = mapped_column(DateTime)
    released_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    released_by: Mapped[str | None] = mapped_column(String(80), nullable=True)   # only from AP-QHOLD sync
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


# --------------------------------------------------------------------------- AG-06 maintenance
class MachineStatus(Base):
    __tablename__ = "machine_status"
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), primary_key=True)
    state: Mapped[str] = mapped_column(String(10), default="UNKNOWN")       # RUN IDLE DOWN UNKNOWN
    reported_state: Mapped[str | None] = mapped_column(String(10), nullable=True)
    state_since: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_heartbeat: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    cycle_time_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    utilization_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    operating_hours: Mapped[float | None] = mapped_column(Float, nullable=True)
    current_batch_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    current_work_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source: Mapped[str] = mapped_column(String(40), default="MES")
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class SensorReading(Base):
    __tablename__ = "sensor_readings"
    __table_args__ = (UniqueConstraint("machine_id", "tag", "observed_at"),
                      Index("ix_sensor_machine_tag_time", "machine_id", "tag", "observed_at"))
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"))
    tag: Mapped[str] = mapped_column(String(40))            # temperature vibration current pressure
    value: Mapped[float] = mapped_column(Float)
    unit: Mapped[str] = mapped_column(String(20))
    observed_at: Mapped[datetime] = mapped_column(DateTime)
    source: Mapped[str] = mapped_column(String(40), default="MQTT")
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class MachineEvent(Base):
    __tablename__ = "machine_events"
    __table_args__ = (Index("ix_mevent_machine_type_time", "machine_id", "event_type", "occurred_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_key: Mapped[str] = mapped_column(String(120), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"))
    event_type: Mapped[str] = mapped_column(String(30))    # STOP START CYCLE FAULT
    occurred_at: Mapped[datetime] = mapped_column(DateTime)
    duration_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    cycle_time_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    failure_code: Mapped[str | None] = mapped_column(String(40), nullable=True)
    batch_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    work_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    details: Mapped[str | None] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(String(40), default="MES")
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class MachineAbnormality(Base):
    __tablename__ = "machine_abnormalities"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dedupe_key: Mapped[str] = mapped_column(String(160), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    abnormality_type: Mapped[str] = mapped_column(String(40))
    severity: Mapped[str] = mapped_column(String(20))
    priority: Mapped[str] = mapped_column(String(4))          # P1 P2 P3
    window_start: Mapped[datetime] = mapped_column(DateTime)
    window_end: Mapped[datetime] = mapped_column(DateTime)
    summary: Mapped[str] = mapped_column(Text)
    evidence: Mapped[dict] = mapped_column(JSON, default=dict)
    affected_batches: Mapped[list] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(80), default="Open")
    correlation_id: Mapped[str] = mapped_column(String(64))
    detected_at: Mapped[datetime] = created()
    source: Mapped[str] = mapped_column(String(40), default="AG-06 rules")      # or "Manual report" / "Breakdown report"
    reported_by: Mapped[str | None] = mapped_column(String(160), nullable=True)
    review_verdict: Mapped[str | None] = mapped_column(String(30), nullable=True)   # true_alert / false_alarm / investigate
    reviewed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class DowntimeRecord(Base):
    __tablename__ = "downtime_records"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    record_key: Mapped[str] = mapped_column(String(120), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    started_at: Mapped[datetime] = mapped_column(DateTime)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    duration_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    reason: Mapped[str] = mapped_column(String(120))
    failure_code: Mapped[str | None] = mapped_column(String(40), nullable=True)
    planned: Mapped[bool] = mapped_column(Boolean, default=False)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class MaintenanceTicket(Base):
    __tablename__ = "maintenance_tickets"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    ticket_no: Mapped[str] = mapped_column(String(40), unique=True)
    dedupe_key: Mapped[str] = mapped_column(String(160), unique=True)
    abnormality_id: Mapped[int | None] = mapped_column(ForeignKey("machine_abnormalities.id"), nullable=True)
    incident_id: Mapped[int | None] = mapped_column(ForeignKey("correlated_incidents.id"), nullable=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    title: Mapped[str] = mapped_column(String(240))
    priority: Mapped[str] = mapped_column(String(4))
    # Draft -> Pending Review -> Approved -> In Progress / Awaiting Spare Parts -> Repair Completed -> Verification Pending
    # -> Closed (or Rejected). Approval and closure are supervisor actions only.
    status: Mapped[str] = mapped_column(String(80), default="Draft")
    blocking: Mapped[bool] = mapped_column(Boolean, default=True)
    breakdown_at: Mapped[datetime] = mapped_column(DateTime)
    known_downtime_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    recurring: Mapped[bool] = mapped_column(Boolean, default=False)
    possible_causes: Mapped[list] = mapped_column(JSON, default=list)
    recommendation: Mapped[str] = mapped_column(Text)
    affected_work_orders: Mapped[list] = mapped_column(JSON, default=list)
    evidence: Mapped[dict] = mapped_column(JSON, default=dict)
    department: Mapped[str] = mapped_column(String(120), default="Maintenance")
    suggested_skill: Mapped[str | None] = mapped_column(String(120), nullable=True)   # recommendation only
    cmms_ref: Mapped[str | None] = mapped_column(String(60), nullable=True)
    cmms_status: Mapped[str | None] = mapped_column(String(80), nullable=True)
    repair_progress: Mapped[list] = mapped_column(JSON, default=list)
    estimated_repair_minutes: Mapped[float | None] = mapped_column(Float, nullable=True)   # CMMS only
    engine: Mapped[str | None] = mapped_column(String(80), nullable=True)
    approved_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    closed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    closed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = created()
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class BreakdownHistory(Base):
    __tablename__ = "breakdown_history"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    record_key: Mapped[str] = mapped_column(String(120), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    failure_code: Mapped[str] = mapped_column(String(40))
    description: Mapped[str] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    source: Mapped[str] = mapped_column(String(40), default="CMMS")
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class PreventiveMaintenance(Base):
    __tablename__ = "preventive_maintenance"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dedupe_key: Mapped[str] = mapped_column(String(160), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    recommendation: Mapped[str] = mapped_column(Text)
    basis: Mapped[list] = mapped_column(JSON, default=list)
    recommended_by: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    status: Mapped[str] = mapped_column(String(80), default="Pending Approval")
    decided_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    source: Mapped[str] = mapped_column(String(40), default="AG-06 rules")        # or "Maintenance record analysis"
    activity_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    maintenance_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    created_at: Mapped[datetime] = created()
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


# --------------------------------------------------------------------------- AG-06 records entered by people
class MachineReading(Base):
    """A machine reading entered on a form or imported from CSV / Excel (fallback for machines without MES / IoT).
    Values that were not measured stay empty; AG-06 processes each reading through the machine.reading.recorded event."""
    __tablename__ = "machine_readings"
    __table_args__ = (Index("ix_reading_machine_time", "machine_id", "observed_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"))
    observed_at: Mapped[datetime] = mapped_column(DateTime)
    shift: Mapped[str | None] = mapped_column(String(10), nullable=True)
    state: Mapped[str | None] = mapped_column(String(10), nullable=True)
    cycle_time_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    operating_minutes: Mapped[float | None] = mapped_column(Float, nullable=True)
    downtime_minutes: Mapped[float | None] = mapped_column(Float, nullable=True)
    stoppage_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    temperature: Mapped[float | None] = mapped_column(Float, nullable=True)
    vibration: Mapped[float | None] = mapped_column(Float, nullable=True)
    current: Mapped[float | None] = mapped_column(Float, nullable=True)
    utilisation_pct: Mapped[float | None] = mapped_column(Float, nullable=True)   # operating / (operating + downtime)
    operator: Mapped[str | None] = mapped_column(String(160), nullable=True)
    observations: Mapped[str | None] = mapped_column(Text, nullable=True)
    measurement_source: Mapped[str | None] = mapped_column(String(60), nullable=True)
    data_source: Mapped[str] = mapped_column(String(20), default="Manual")         # Manual / Imported
    import_id: Mapped[int | None] = mapped_column(ForeignKey("reading_imports.id"), nullable=True)
    entered_by: Mapped[str] = mapped_column(String(80))
    status: Mapped[str] = mapped_column(String(80), default="Received")           # Received / Processed
    result: Mapped[dict] = mapped_column(JSON, default=dict)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = created()


class ReadingImport(Base):
    __tablename__ = "reading_imports"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    filename: Mapped[str] = mapped_column(String(200))
    file_type: Mapped[str] = mapped_column(String(10))
    rows_total: Mapped[int] = mapped_column(Integer)
    rows_stored: Mapped[int] = mapped_column(Integer)
    rows_skipped: Mapped[int] = mapped_column(Integer, default=0)
    machines: Mapped[list] = mapped_column(JSON, default=list)
    imported_by: Mapped[str] = mapped_column(String(80))
    status: Mapped[str] = mapped_column(String(80), default="Received")
    created_at: Mapped[datetime] = created()


class BreakdownReport(Base):
    __tablename__ = "breakdown_reports"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    report_no: Mapped[str] = mapped_column(String(40), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime)
    breakdown_type: Mapped[str] = mapped_column(String(40))
    failure_code: Mapped[str | None] = mapped_column(String(40), nullable=True)
    description: Mapped[str] = mapped_column(Text)
    machine_condition: Mapped[str] = mapped_column(String(40))
    symptoms: Mapped[list] = mapped_column(JSON, default=list)
    production_interrupted: Mapped[bool] = mapped_column(Boolean, default=False)
    work_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    priority_recommended: Mapped[str | None] = mapped_column(String(4), nullable=True)   # reporter's view
    priority: Mapped[str | None] = mapped_column(String(4), nullable=True)               # after AG-06 rules
    reported_by: Mapped[str] = mapped_column(String(160))
    entered_by: Mapped[str] = mapped_column(String(80))
    status: Mapped[str] = mapped_column(String(80), default="Received")   # Received / Processed / Duplicate
    duplicate_of: Mapped[str | None] = mapped_column(String(40), nullable=True)
    abnormality_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    ticket_no: Mapped[str | None] = mapped_column(String(40), nullable=True)
    analysis: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = created()
    processed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class RepairUpdate(Base):
    __tablename__ = "repair_updates"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    ticket_id: Mapped[int] = mapped_column(ForeignKey("maintenance_tickets.id"), index=True)
    status: Mapped[str] = mapped_column(String(80))
    inspection_findings: Mapped[str | None] = mapped_column(Text, nullable=True)
    verified_cause: Mapped[str | None] = mapped_column(Text, nullable=True)        # verified by the engineer, not the AI
    repair_action: Mapped[str | None] = mapped_column(Text, nullable=True)
    spare_parts: Mapped[list] = mapped_column(JSON, default=list)
    technician: Mapped[str | None] = mapped_column(String(160), nullable=True)
    repair_started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    estimated_completion_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    actual_completion_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    remarks: Mapped[str | None] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(String(20), default="Manual")             # Manual / CMMS
    entered_by: Mapped[str] = mapped_column(String(80))
    created_at: Mapped[datetime] = created()


class MaintenanceActivity(Base):
    __tablename__ = "maintenance_activities"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    activity_no: Mapped[str] = mapped_column(String(40), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    maintenance_type: Mapped[str] = mapped_column(String(40))
    scheduled_date: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    actual_date: Mapped[datetime] = mapped_column(DateTime)
    checklist: Mapped[list] = mapped_column(JSON, default=list)            # [{item, result: OK / Not OK / N/A, note}]
    components_inspected: Mapped[list] = mapped_column(JSON, default=list)
    components_replaced: Mapped[list] = mapped_column(JSON, default=list)  # [{part, qty}]
    lubrication: Mapped[str | None] = mapped_column(Text, nullable=True)
    observed_abnormalities: Mapped[str | None] = mapped_column(Text, nullable=True)
    engineer: Mapped[str] = mapped_column(String(160))
    next_recommended_date: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    remarks: Mapped[str | None] = mapped_column(Text, nullable=True)
    pm_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    entered_by: Mapped[str] = mapped_column(String(80))
    status: Mapped[str] = mapped_column(String(80), default="Received")
    analysis: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = created()
    processed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class AlertReview(Base):
    __tablename__ = "alert_reviews"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    abnormality_id: Mapped[int] = mapped_column(ForeignKey("machine_abnormalities.id"), index=True)
    verdict: Mapped[str] = mapped_column(String(30))
    findings: Mapped[str] = mapped_column(Text)
    actual_cause: Mapped[str | None] = mapped_column(Text, nullable=True)
    recommended_action: Mapped[str | None] = mapped_column(Text, nullable=True)
    remarks: Mapped[str | None] = mapped_column(Text, nullable=True)
    reviewed_by: Mapped[str] = mapped_column(String(80))
    created_at: Mapped[datetime] = created()


class ReturnToServiceRequest(Base):
    __tablename__ = "return_to_service_requests"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    request_no: Mapped[str] = mapped_column(String(40), unique=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    ticket_no: Mapped[str | None] = mapped_column(String(40), nullable=True)
    repair_completed: Mapped[bool] = mapped_column(Boolean)
    inspection_results: Mapped[str] = mapped_column(Text)
    test_run_results: Mapped[str] = mapped_column(Text)
    safety_verified: Mapped[bool] = mapped_column(Boolean)
    remarks: Mapped[str | None] = mapped_column(Text, nullable=True)
    requested_by: Mapped[str] = mapped_column(String(80))
    status: Mapped[str] = mapped_column(String(80), default="Pending")      # Pending / Approved / Rejected
    decided_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    decision_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = created()


class ThresholdChange(Base):
    __tablename__ = "threshold_changes"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"), index=True)
    changed_by: Mapped[str] = mapped_column(String(80))
    role: Mapped[str | None] = mapped_column(String(60), nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    changes: Mapped[dict] = mapped_column(JSON, default=dict)               # {key: {old, new}}
    created_at: Mapped[datetime] = created()


class Attachment(Base):
    """Photos and documents attached to breakdown reports, repair updates and maintenance records (stored in the DB)."""
    __tablename__ = "attachments"
    __table_args__ = (Index("ix_attachment_owner", "owner_type", "owner_id"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    owner_type: Mapped[str] = mapped_column(String(20))
    owner_id: Mapped[int] = mapped_column(Integer)
    filename: Mapped[str] = mapped_column(String(200))
    content_type: Mapped[str] = mapped_column(String(100))
    size: Mapped[int] = mapped_column(Integer)
    data: Mapped[bytes] = mapped_column(LargeBinary)
    uploaded_by: Mapped[str] = mapped_column(String(80))
    created_at: Mapped[datetime] = created()


class MachineRiskScore(Base):
    __tablename__ = "machine_risk_scores"
    __table_args__ = (Index("ix_risk_machine_time", "machine_id", "computed_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    machine_id: Mapped[str] = mapped_column(ForeignKey("machines.id"))
    score: Mapped[float] = mapped_column(Float)
    level: Mapped[str] = mapped_column(String(10))
    factors: Mapped[list] = mapped_column(JSON, default=list)
    completeness_pct: Mapped[float] = mapped_column(Float)
    missing_data: Mapped[list] = mapped_column(JSON, default=list)
    model_version: Mapped[str] = mapped_column(String(30), default="rules-v1")
    explanation: Mapped[str | None] = mapped_column(Text, nullable=True)
    computed_at: Mapped[datetime] = created()


# --------------------------------------------------------------------------- AG-07 supplier quality (to Procurement)
# Tables work_order_risks, dispatch_checks and customer_order_alerts belonged to agents removed from scope.
# They are no longer mapped, but existing rows in older databases are kept untouched (history).
class SupplierQualityFlag(Base):
    """AG-07 supplier quality analysis: incoming-inspection (IQC) statistics above the review threshold, shared
    with Procurement. A statistic for a buyer to review - never a supplier block, PO change or root-cause claim."""
    __tablename__ = "supplier_quality_flags"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dedupe_key: Mapped[str] = mapped_column(String(200), unique=True)
    supplier: Mapped[str] = mapped_column(String(160))
    period_from: Mapped[str] = mapped_column(String(10))
    period_to: Mapped[str] = mapped_column(String(10))
    lots: Mapped[int] = mapped_column(Integer)
    inspected: Mapped[int] = mapped_column(Integer)
    rejected: Mapped[int] = mapped_column(Integer)
    rejection_pct: Mapped[float] = mapped_column(Float)
    threshold_pct: Mapped[float] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(80), default="Review recommended")   # / Reviewed
    reviewed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    created_at: Mapped[datetime] = created()
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


# --------------------------------------------------------------------------- multi-agent infrastructure
class Agent(Base):
    __tablename__ = "agents"
    id: Mapped[str] = mapped_column(ID, primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    department: Mapped[str] = mapped_column(String(60))
    system_prompt: Mapped[str] = mapped_column(Text)
    tools: Mapped[list] = mapped_column(JSON, default=list)
    permissions: Mapped[list] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(80), default="Running")
    paused: Mapped[bool] = mapped_column(Boolean, default=False)
    current_task: Mapped[str | None] = mapped_column(String(240), nullable=True)
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    run_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    lease_owner: Mapped[str | None] = mapped_column(String(80), nullable=True)
    lease_until: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    counters: Mapped[dict] = mapped_column(JSON, default=dict)


class AgentConfiguration(Base):
    __tablename__ = "agent_configurations"
    __table_args__ = (UniqueConstraint("agent_id", "key"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(64))       # AG-06, AG-07, SYSTEM, SIMULATOR
    key: Mapped[str] = mapped_column(String(80))
    value: Mapped[dict | list | str | float | int | bool | None] = mapped_column(JSON)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)


class AgentEvent(Base):
    __tablename__ = "agent_events"
    __table_args__ = (Index("ix_event_target_status", "target_agent", "status", "next_attempt_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True)
    dedupe_key: Mapped[str] = mapped_column(String(200), unique=True)
    event_type: Mapped[str] = mapped_column(String(60))
    source_agent: Mapped[str] = mapped_column(String(20))
    target_agent: Mapped[str | None] = mapped_column(String(20), nullable=True)
    correlation_id: Mapped[str] = mapped_column(String(64), index=True)
    causation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    hop: Mapped[int] = mapped_column(Integer, default=0)
    machine_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    batch_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    product_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    work_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    production_start: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    production_end: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    payload: Mapped[dict] = mapped_column(JSON, default=dict)
    evidence_refs: Mapped[list] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(80), default="pending")   # pending processing processed failed dead skipped
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = created()
    processed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class AgentExecutionLog(Base):
    __tablename__ = "agent_execution_logs"
    __table_args__ = (Index("ix_log_agent_time", "agent_id", "created_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(20))
    run_id: Mapped[str] = mapped_column(String(64))
    step: Mapped[str] = mapped_column(String(60))
    message: Mapped[str] = mapped_column(Text)
    level: Mapped[str] = mapped_column(String(10), default="info")
    correlation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    refs: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = created()


class CorrelatedIncident(Base):
    __tablename__ = "correlated_incidents"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    incident_no: Mapped[str] = mapped_column(String(40), unique=True)
    dedupe_key: Mapped[str] = mapped_column(String(200), unique=True)
    correlation_id: Mapped[str] = mapped_column(String(64))
    machine_id: Mapped[str] = mapped_column(String(120))
    product_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    batch_id: Mapped[str] = mapped_column(String(120))
    window_start: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    window_end: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    abnormality_id: Mapped[int | None] = mapped_column(ForeignKey("machine_abnormalities.id"), nullable=True)
    spike_id: Mapped[int | None] = mapped_column(ForeignKey("rejection_spikes.id"), nullable=True)
    machine_abnormality: Mapped[str | None] = mapped_column(Text, nullable=True)
    rejection_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    baseline_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    possible_relationship: Mapped[str] = mapped_column(Text)
    caveats: Mapped[list] = mapped_column(JSON, default=list)
    missing_information: Mapped[list] = mapped_column(JSON, default=list)
    recommended_verification: Mapped[list] = mapped_column(JSON, default=list)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    departments: Mapped[list] = mapped_column(JSON, default=list)
    review_status: Mapped[str] = mapped_column(String(80), default="Pending Human Review")
    reviewed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    review_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = created()
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)


class IncidentEvidence(Base):
    __tablename__ = "incident_evidence"
    __table_args__ = (UniqueConstraint("incident_id", "reference"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    incident_id: Mapped[int] = mapped_column(ForeignKey("correlated_incidents.id"), index=True)
    source_agent: Mapped[str] = mapped_column(String(20))
    kind: Mapped[str] = mapped_column(String(40))          # observation / hypothesis
    reference: Mapped[str] = mapped_column(String(160))
    summary: Mapped[str] = mapped_column(Text)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    data: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = created()


class AutomationJob(Base):
    __tablename__ = "automation_jobs"
    __table_args__ = (Index("ix_job_agent_status", "agent_id", "status", "run_after"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    job_key: Mapped[str] = mapped_column(String(200), unique=True)
    agent_id: Mapped[str] = mapped_column(String(20))
    kind: Mapped[str] = mapped_column(String(40))
    status: Mapped[str] = mapped_column(String(80), default="queued")   # queued running done failed dead
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, default=4)
    run_after: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    payload: Mapped[dict] = mapped_column(JSON, default=dict)
    result: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = created()
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class Notification(Base):
    __tablename__ = "notifications"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dedupe_key: Mapped[str] = mapped_column(String(200), unique=True)
    recipient: Mapped[str] = mapped_column(String(60), index=True)   # department / role group
    title: Mapped[str] = mapped_column(String(240))
    body: Mapped[str] = mapped_column(Text)
    severity: Mapped[str] = mapped_column(String(20), default="info")
    priority: Mapped[str | None] = mapped_column(String(4), nullable=True)
    source_agent: Mapped[str] = mapped_column(String(20))
    ref_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    ref_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    delivery_status: Mapped[str] = mapped_column(String(60), default="Delivered (in-app)")
    created_at: Mapped[datetime] = created()
    read_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)



class EmailOutbox(Base):
    """One email (per notification and address, or one per event for the HUB_EMAIL_ALL_TO / _CC group). Sent by the
    email dispatcher with retries; the row is the delivery record."""
    __tablename__ = "email_outbox"
    __table_args__ = (Index("ix_email_outbox_status", "status", "next_attempt_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dedupe_key: Mapped[str] = mapped_column(String(260), unique=True)
    notification_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    department: Mapped[str | None] = mapped_column(String(60), nullable=True)
    to_address: Mapped[str] = mapped_column(String(254))                    # first (or only) recipient
    to_addresses: Mapped[str | None] = mapped_column(Text, nullable=True)   # all To recipients, comma separated
    cc_addresses: Mapped[str | None] = mapped_column(Text, nullable=True)   # Cc recipients, comma separated
    subject: Mapped[str] = mapped_column(String(300))
    body: Mapped[str] = mapped_column(Text)
    severity: Mapped[str] = mapped_column(String(20), default="info")
    status: Mapped[str] = mapped_column(String(80), default="Pending")   # Pending | Sending | Sent | Failed | Expired
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    claimed_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    created_at: Mapped[datetime] = created()
    sent_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    is_test: Mapped[bool] = mapped_column(Boolean, default=False)
    is_simulated: Mapped[bool] = mapped_column(Boolean, default=False)
    requested_by: Mapped[str | None] = mapped_column(String(80), nullable=True)

class AuditLog(Base):
    __tablename__ = "audit_logs"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    actor: Mapped[str] = mapped_column(String(80))
    actor_role: Mapped[str | None] = mapped_column(String(60), nullable=True)
    action: Mapped[str] = mapped_column(String(80))
    target: Mapped[str | None] = mapped_column(String(160), nullable=True)
    allowed: Mapped[bool] = mapped_column(Boolean, default=True)
    details: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = created()


class SchemaMigration(Base):
    __tablename__ = "schema_migrations"
    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    applied_at: Mapped[datetime] = created()
