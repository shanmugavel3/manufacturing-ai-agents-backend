"""Email configuration endpoints (registered on the hub router, ``/api/hub/email/...``).

SMTP server settings are read-only here: they come from backend environment variables, and the password is
never returned. Administrators choose which addresses receive each department's notifications. Every change,
test and retry is audited.
"""
from typing import Literal

from fastapi import Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select

from services import mailer
from routes.hub import hub_of, need, router, to_dict
from services.models import EmailOutbox
from services.security import audit

ENV_VARIABLES = [
    ("HUB_SMTP_HOST", "SMTP server, e.g. smtp.gmail.com or smtp.office365.com"),
    ("HUB_SMTP_PORT", "587 for STARTTLS, 465 for SSL"),
    ("HUB_SMTP_SECURITY", "starttls (default), ssl or none"),
    ("HUB_SMTP_USERNAME", "Login for the SMTP server (often the sender mailbox)"),
    ("HUB_SMTP_PASSWORD", "Password or app password (Gmail: 16-letter App Password); stays in the backend environment"),
    ("HUB_SMTP_FROM", "Sender, e.g. Manufacturing AI Hub <ai-hub@yourcompany.com>"),
    ("HUB_SMTP_ALLOWED_DOMAINS", "Optional: only these recipient domains, e.g. yourcompany.com"),
    ("HUB_PUBLIC_URL", "Optional: hub address used for the link in each email"),
    ("HUB_EMAIL_ALL_TO", 'Optional: To line of the email sent for every notification. A list: ["a@x.com", "b@y.com"] or comma separated'),
    ("HUB_EMAIL_ALL_CC", 'Optional: Cc line of the email sent for every notification. A list: ["c@x.com", "d@y.com"] or comma separated'),
]


class EmailRouting(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool
    min_severity: Literal["info", "warning", "critical"]
    routes: dict[str, list[str]]
    all_to: list[str] = Field(default_factory=list, max_length=20)


class TestEmail(BaseModel):
    model_config = ConfigDict(extra="forbid")
    to: str = Field(min_length=3, max_length=254)


def _config(hub, session):
    stats = dict(session.execute(select(EmailOutbox.status, func.count()).group_by(EmailOutbox.status)).all())
    return {"smtp": hub.smtp.public(), **mailer.routing(session), "departments": list(mailer.DEPARTMENTS),
            "severities": list(mailer.SEVERITIES), "environment": [{"name": n, "purpose": p} for n, p in ENV_VARIABLES],
            "outbox": {s: stats.get(s, 0) for s in ("Pending", "Sending", "Sent", "Failed", "Expired")}}


@router.get("/email/config")
def email_config(request: Request, user=Depends(need("settings.edit"))):
    hub = hub_of(request)
    with hub.db.session(readonly=True) as session:
        return _config(hub, session)


@router.put("/email/config")
def save_email_config(body: EmailRouting, request: Request, user=Depends(need("settings.edit"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        try:
            old, new = mailer.save_routing(session, enabled=body.enabled, min_severity=body.min_severity,
                                           routes=body.routes, smtp=hub.smtp, all_to=body.all_to)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        audit(session, user.username, "email.config", "email routing", role=user.role, old=old, new=new)
        session.flush()
        return _config(hub, session)


@router.post("/email/test")
def send_test_email(body: TestEmail, request: Request, user=Depends(need("settings.edit"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        try:
            row = mailer.queue_test(session, hub.smtp, body.to, user.username)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        row_id = row.id
        audit(session, user.username, "email.test", row.to_address, role=user.role, outbox_id=row_id)
    mailer.dispatch(hub, owner=f"test:{user.username}", only_id=row_id)        # send now so the result is immediate
    with hub.db.session(readonly=True) as session:
        row = session.get(EmailOutbox, row_id)
        return {"status": row.status, "error": row.last_error, "to": row.to_address, "outbox_id": row.id}


@router.get("/email/outbox")
def email_outbox(request: Request, status: str | None = None, limit: int = Query(200, le=1000), user=Depends(need("audit.view"))):
    with hub_of(request).db.session(readonly=True) as session:
        query = select(EmailOutbox)
        if status:
            query = query.where(EmailOutbox.status == status)
        return [to_dict(r, exclude=("body", "claimed_by")) for r in session.scalars(query.order_by(EmailOutbox.id.desc()).limit(limit)).all()]


@router.post("/email/outbox/{outbox_id}/retry")
def retry_email(outbox_id: int, request: Request, user=Depends(need("settings.edit"))):
    hub = hub_of(request)
    with hub.db.session() as session:
        row = session.get(EmailOutbox, outbox_id)
        if not row:
            raise HTTPException(404, "Email not found")
        if row.status not in {"Failed", "Expired"}:
            raise HTTPException(409, f"Only failed or expired emails can be retried (this one is {row.status})")
        if not hub.smtp.configured:
            raise HTTPException(422, "SMTP is not configured")
        row.status, row.attempts, row.last_error, row.next_attempt_at = "Pending", 0, None, mailer.utcnow()
        row.created_at = mailer.utcnow()                    # a manual retry restarts the 24-hour delivery window
        audit(session, user.username, "email.retry", row.to_address, role=user.role, outbox_id=row.id)
    mailer.dispatch(hub, owner=f"retry:{user.username}", only_id=outbox_id)
    with hub.db.session(readonly=True) as session:
        return to_dict(session.get(EmailOutbox, outbox_id), exclude=("body", "claimed_by"))
