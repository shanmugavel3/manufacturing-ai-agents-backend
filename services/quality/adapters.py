import csv
from datetime import date, datetime, time, timezone
from io import BytesIO, StringIO
from pathlib import Path
from zipfile import ZipFile

import httpx
from openpyxl import load_workbook
from pydantic import ValidationError

from services.quality.models import InspectionLot, Snapshot

MAX_UPLOAD_BYTES = 2_000_000
MAX_WORKBOOK_BYTES = 20_000_000


def import_workbook(name: str, data: bytes) -> list[InspectionLot]:
    """Read a CSV export or the first sheet of an Excel workbook."""
    if not data or len(data) > MAX_UPLOAD_BYTES:
        raise ValueError("Upload must be between 1 byte and 2 MB")
    extension = Path(name).suffix.lower()
    if extension == ".csv":
        return parse_rows(csv.reader(StringIO(data.decode("utf-8-sig"), newline="")))
    if extension != ".xlsx":
        raise ValueError("Use an .xlsx workbook or UTF-8 .csv file")
    with ZipFile(BytesIO(data)) as archive:
        if sum(file.file_size for file in archive.infolist()) > MAX_WORKBOOK_BYTES:
            raise ValueError("Expanded workbook exceeds 20 MB")
    book = load_workbook(BytesIO(data), read_only=True, data_only=True, keep_links=False)
    try:
        return parse_rows(book.worksheets[0].values)
    finally:
        book.close()


def parse_rows(rows) -> list[InspectionLot]:
    rows = iter(rows)
    fields = [str(value).strip() if value is not None else "" for value in next(rows, ())]
    if not fields or "" in fields or len(set(fields)) != len(fields):
        raise ValueError("Headers must be unique and nonblank")
    required = {key for key, field in InspectionLot.model_fields.items() if field.is_required()}
    if not required.issubset(fields) or set(fields) - InspectionLot.model_fields.keys():
        raise ValueError("Headers must match the inspection-lot schema")
    lots = []
    for number, values in enumerate(rows, start=2):
        if number > 5001:
            raise ValueError("An import is limited to 5,000 rows")
        if len(values) > len(fields):
            raise ValueError(f"Row {number} has more cells than headers")
        record = {key: value for key, value in zip(fields, values) if value not in ("", None)}
        if not record:
            continue
        for key in ("source_timestamp", "inspection_started_at"):
            value = record.get(key)
            if isinstance(value, date):
                if not isinstance(value, datetime):
                    value = datetime.combine(value, time())
                record[key] = value.replace(tzinfo=value.tzinfo or timezone.utc)
        if "defect_codes" in record:
            record["defect_codes"] = [
                code.strip() for code in str(record["defect_codes"]).split("|") if code.strip()
            ]
        try:
            lots.append(InspectionLot.model_validate(record))
        except ValidationError as exc:
            problems = ", ".join(f"{error['loc'][0] if error['loc'] else 'lot'}: {error['msg']}"
                                 for error in exc.errors(include_input=False))
            raise ValueError(f"Row {number}: {problems}") from exc
    if not lots:
        raise ValueError("The file has no inspection lots")
    return lots


class DemoGateway:
    def __init__(self, snapshot: Snapshot):
        self.data = snapshot

    def snapshot(self) -> Snapshot:
        return self.data

    def deliver(self, event_id: str, payload: dict) -> str:
        """The local outbox is the demo inbox for every recipient."""
        return "Delivered"


class ReadOnlyGateway:
    """Only normalized reads and notifications are exposed to the agent."""

    def __init__(self, base_url: str, token: str, notification_channels=None):
        self.base_url = base_url.rstrip("/")
        url = httpx.URL(self.base_url)
        if url.scheme != "https" or not url.host or url.query or url.fragment or url.userinfo:
            raise ValueError("AG07_GATEWAY_URL must be an HTTPS base URL")
        self.headers = {"Authorization": f"Bearer {token}"}
        self.notification_channels = notification_channels or {}

    def snapshot(self) -> Snapshot:
        response = httpx.get(f"{self.base_url}/snapshot", headers=self.headers, timeout=20)
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, dict) or not isinstance(data.get("lots", []), list):
            return Snapshot.model_validate(data)
        lots, rejected = [], []
        for index, candidate in enumerate(data.get("lots", [])):
            try:
                lots.append(InspectionLot.model_validate(candidate))
            except ValidationError as exc:
                source_id = candidate.get("source_id") if isinstance(candidate, dict) else None
                rejected.append({
                    "reference": source_id[:120] if isinstance(source_id, str) else f"snapshot lot {index + 1}",
                    "fields": [".".join(map(str, issue["loc"])) or "record" for issue in exc.errors()][:15],
                })
        snapshot = Snapshot.model_validate({**data, "lots": lots})
        snapshot._rejected_lots = rejected
        return snapshot

    def deliver(self, event_id: str, payload: dict) -> str:
        channels = self.notification_channels.get(payload["recipient"])
        if channels:
            payload = {**payload, "channels": channels}
        response = httpx.post(
            f"{self.base_url}/notifications", json=payload,
            headers={**self.headers, "Idempotency-Key": event_id}, timeout=10,
        )
        response.raise_for_status()
        if response.content:
            try:
                receipt = response.json()
                if isinstance(receipt, dict) and receipt.get("status") in ("Delivered", "Failed"):
                    return receipt["status"]
            except ValueError:
                pass
        return "Sent"
