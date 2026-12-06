from datetime import date
import re

from services.quality.models import Complaint
from services.quality.store import row


LABELS = {
    "customer_name": ("customer", "customer name", "company"),
    "customer_contact": ("contact", "email", "contact email"),
    "product": ("product", "product id", "part", "part number"),
    "batch": ("batch", "batch id", "batch number", "lot"),
    "defect_description": ("defect", "defect description"),
    "complaint_date": ("complaint date",),
}


def extract_complaint(complaint: Complaint):
    """Use labeled source text for missing fields without guessing identities or dates."""
    values = row(complaint)
    lines = {}
    for line in complaint.description.splitlines():
        match = re.fullmatch(r"\s*([a-zA-Z ]+):\s*(\S.*?)\s*", line)
        if match:
            key, value = match.groups()
            lines.setdefault(key.lower().strip(), set()).add(value)
    for field, labels in LABELS.items():
        if values[field] is not None:
            continue
        candidates = set().union(*(lines.get(label, set()) for label in labels))
        if len(candidates) != 1:
            continue
        value = candidates.pop()
        limit = {"customer_contact": 320, "defect_description": 4000}.get(field, 120)
        if len(value) > limit:
            continue
        if field == "complaint_date":
            try:
                value = date.fromisoformat(value).isoformat()
            except ValueError:
                continue
        values[field] = value
    return Complaint.model_validate(values)
