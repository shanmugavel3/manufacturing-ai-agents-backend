from datetime import date, timezone
from typing import Annotated, Literal

from pydantic import (
    AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, PrivateAttr, StrictBool, StringConstraints,
    field_validator, model_validator,
)

Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
SourceTime = Annotated[AwareDatetime, AfterValidator(lambda value: value.astimezone(timezone.utc))]
Stage = Literal["IQC", "IPQC", "FQC"]
Outcome = Literal["pass", "fail", "pending"]
Severity = Literal["minor", "major", "critical"]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_id: Identifier
    source_timestamp: SourceTime


class InspectionLot(Record):
    product: Identifier
    batch: Identifier
    stage: Stage | None = None
    inspected: int = Field(gt=0, le=1_000_000_000)
    rejected: int = Field(ge=0)
    accepted: int | None = Field(default=None, ge=0)
    defect_codes: list[Identifier] = Field(default_factory=list, max_length=100)
    defect_category: Identifier | None = None
    severity: Severity | None = None
    machine: Identifier | None = None
    shift: Identifier | None = None
    supplier: Identifier | None = None
    material_batch: Identifier | None = None
    inspection_started_at: SourceTime | None = None

    @field_validator("inspected", "accepted", "rejected", mode="before")
    @classmethod
    def validate_quantities(cls, value):
        if isinstance(value, bool):
            raise ValueError("quantities must be integers")
        return value

    @model_validator(mode="after")
    def validate_lot(self):
        if self.rejected > self.inspected:
            raise ValueError("rejected cannot exceed inspected")
        if self.accepted is not None and self.accepted != self.inspected - self.rejected:
            raise ValueError("accepted plus rejected must equal inspected")
        if self.defect_codes and not self.rejected:
            raise ValueError("defect codes require rejected quantity")
        if self.inspection_started_at and self.inspection_started_at > self.source_timestamp:
            raise ValueError("inspection_started_at cannot follow source_timestamp")
        self.defect_codes = sorted(set(self.defect_codes))
        return self


class Maintenance(Record):
    machine: Identifier
    started_at: SourceTime
    ended_at: SourceTime
    description: str = Field(min_length=1, max_length=2000)

    @model_validator(mode="after")
    def validate_window(self):
        if self.ended_at < self.started_at:
            raise ValueError("maintenance end precedes start")
        return self


class MaterialHistory(Record):
    material_batch: Identifier
    supplier: Identifier | None = None
    outcome: Outcome
    description: str = Field(min_length=1, max_length=2000)


class ProductionRecord(Record):
    product: Identifier
    batch: Identifier
    machine: Identifier | None = None
    shift: Identifier | None = None
    material_batch: Identifier | None = None
    description: str = Field(min_length=1, max_length=2000)


class MachineReading(Record):
    machine: Identifier
    batch: Identifier | None = None
    parameter: Identifier
    value: float = Field(allow_inf_nan=False)
    unit: Identifier
    condition: Literal["in_range", "out_of_range", "unknown"] = "unknown"


class BatchStatus(Record):
    batch: Identifier
    held: StrictBool | None = None
    final_inspection: Outcome
    clearance_confirmed: StrictBool
    reason: str = Field(min_length=1, max_length=500)


class OrderStatus(Record):
    order: Identifier
    batches: list[Identifier] = Field(min_length=1, max_length=500)


class ReceiptStatus(Record):
    receipt: Identifier
    material_batch: Identifier
    incoming_inspection: Outcome
    grn_confirmed: StrictBool
    reason: str = Field(min_length=1, max_length=500)


class Complaint(Record):
    channel: Literal["email", "portal"]
    classification: Identifier
    classified_at: SourceTime
    subject: str = Field(min_length=1, max_length=240)
    description: str = Field(min_length=1, max_length=8000)
    product: Identifier | None = None
    batch: Identifier | None = None
    customer_name: Identifier | None = None
    customer_contact: str | None = Field(default=None, max_length=320)
    complaint_date: date | None = None
    defect_description: str | None = Field(default=None, max_length=4000)

    @model_validator(mode="after")
    def validate_classification(self):
        if self.classified_at < self.source_timestamp:
            raise ValueError("classification precedes receipt")
        return self


class ComplaintMessage(Record):
    channel: Literal["email", "portal"]
    subject: str = Field(min_length=1, max_length=240)
    description: str = Field(min_length=1, max_length=8000)


class CapaAction(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action_id: Identifier
    description: str = Field(min_length=1, max_length=2000)
    status: Literal["pending", "in_progress", "completed"]
    owner: Identifier | None = None
    due_date: date | None = None
    implemented_at: SourceTime | None = None


class CapaStatus(Record):
    draft_id: Identifier
    status: Literal["open", "in_progress", "closed"]
    due_date: date | None = None
    finding: str | None = Field(default=None, max_length=4000)
    finding_confirmed: StrictBool = False
    closed_at: SourceTime | None = None
    owner: Identifier | None = None
    product: Identifier | None = None
    batch: Identifier | None = None
    defect_codes: list[Identifier] = Field(default_factory=list, max_length=100)
    actions: list[CapaAction] = Field(default_factory=list, max_length=100)

    @model_validator(mode="after")
    def validate_closure(self):
        if self.closed_at and (self.status != "closed" or self.closed_at > self.source_timestamp):
            raise ValueError("invalid QMS closure timestamp")
        if self.finding_confirmed and (not self.closed_at or not self.finding or not self.finding.strip()):
            raise ValueError("a confirmed finding requires QMS closure evidence")
        if len({action.action_id for action in self.actions}) != len(self.actions):
            raise ValueError("CAPA action IDs must be unique")
        if any(action.implemented_at and (
            action.status != "completed" or action.implemented_at > self.source_timestamp
        ) for action in self.actions):
            raise ValueError("implementation timestamps require completed actions and cannot follow observation")
        self.defect_codes = sorted(set(self.defect_codes))
        return self


class ComplaintStatus(Record):
    ticket_id: Identifier
    status: Literal["open", "in_progress", "resolved", "closed"]
    product: Identifier | None = None
    batch: Identifier | None = None


class DeliveryReceipt(Record):
    notification_id: Identifier
    status: Literal["Sent", "Delivered", "Failed"]


class ReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    draft_id: Identifier
    communication: str = Field(min_length=1, max_length=4000)
    named_supplier: Identifier


class Snapshot(BaseModel):
    """Normalized, read-only source data exposed by the integration gateway."""

    model_config = ConfigDict(extra="forbid")
    _rejected_lots: list[dict] = PrivateAttr(default_factory=list)
    lots: list[InspectionLot] = Field(default_factory=list)
    maintenance: list[Maintenance] = Field(default_factory=list)
    production: list[ProductionRecord] = Field(default_factory=list)
    machine_readings: list[MachineReading] = Field(default_factory=list)
    materials: list[MaterialHistory] = Field(default_factory=list)
    batches: list[BatchStatus] = Field(default_factory=list)
    orders: list[OrderStatus] = Field(default_factory=list)
    receipts: list[ReceiptStatus] = Field(default_factory=list)
    complaints: list[Complaint] = Field(default_factory=list)
    complaint_messages: list[ComplaintMessage] = Field(default_factory=list)
    delivery_receipts: list[DeliveryReceipt] = Field(default_factory=list)
    complaint_status: list[ComplaintStatus] = Field(default_factory=list)
    capa: list[CapaStatus] = Field(default_factory=list)
    products: list[Identifier] = Field(default_factory=list)
