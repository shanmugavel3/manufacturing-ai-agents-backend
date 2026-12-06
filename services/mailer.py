"""Email delivery of department notifications over SMTP.

* SMTP server, login and password come only from environment variables (backend/.env). The password is never
  stored in the database, returned by the API or written to logs.
* Which addresses receive each department's notifications is configured by an administrator in the hub
  (agent_configurations, agent_id "EMAIL"), with a minimum severity and an on/off switch. Every change is audited.
* "Every notification" addresses receive every notification, at every severity, once per event (not once per
  department). ``HUB_EMAIL_ALL_TO`` and ``HUB_EMAIL_ALL_CC`` in backend/.env take a list (JSON array such as
  ``["a@x.com", "b@y.com"]`` or comma separated): each event is ONE email with the HUB_EMAIL_ALL_TO people on the To line
  and the HUB_EMAIL_ALL_CC people on the Cc line. The list in Settings > Email gets one copy per address.
* Only internal department inboxes are emailed. Customer messages are never sent by the hub (see
  ``customer.send`` in FORBIDDEN_ACTIONS). ``HUB_SMTP_ALLOWED_DOMAINS`` restricts recipients to company domains.
* Each email is a row in ``email_outbox`` (the delivery record). The dispatcher claims rows atomically, so an API
  thread and an external worker never send the same email twice, and retries failures with backoff.
"""
from dataclasses import dataclass, field
from datetime import timedelta
import json
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
import logging
import os
import re
import smtplib
import ssl

from sqlalchemy import select, update

from services.db import utcnow
from services.models import AgentConfiguration, AuditLog, EmailOutbox

LOG = logging.getLogger("hub.email")

DEPARTMENTS = ("Quality", "Maintenance", "Production", "Master", "Management", "Logistics", "Procurement", "Sales")
SEVERITIES = ("info", "warning", "critical")
ADDRESS = re.compile(r"^[A-Za-z0-9._%+'-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}$")
MAX_ATTEMPTS = 5
MAX_ADDRESSES = 20
PENDING_TTL = timedelta(hours=24)          # undelivered emails older than this are expired, not sent late
CONFIG_AGENT = "EMAIL"


@dataclass(frozen=True)
class SmtpSettings:
    host: str = ""
    port: int = 587
    username: str = ""
    password: str = field(default="", repr=False)
    sender: str = ""
    security: str = "starttls"            # starttls | ssl | none
    timeout: int = 20
    allowed_domains: tuple = ()
    public_url: str = ""

    @property
    def configured(self):
        return bool(self.host and self.sender)

    def public(self):
        """What the API may show: never the password."""
        return {"configured": self.configured, "host": self.host or None, "port": self.port, "security": self.security,
                "sender": self.sender or None, "username": self.username or None, "password_set": bool(self.password),
                "allowed_domains": list(self.allowed_domains), "public_url": self.public_url or None,
                "timeout_seconds": self.timeout}


def load_smtp():
    """Read HUB_SMTP_* from the environment (backend/.env is loaded by load_settings)."""
    security = os.getenv("HUB_SMTP_SECURITY", "starttls").strip().lower()
    if security not in {"starttls", "ssl", "none"}:
        raise ValueError("HUB_SMTP_SECURITY must be starttls, ssl or none")
    port = int(os.getenv("HUB_SMTP_PORT", "465" if security == "ssl" else "587"))
    if not 1 <= port <= 65535:
        raise ValueError("HUB_SMTP_PORT must be between 1 and 65535")
    host = os.getenv("HUB_SMTP_HOST", "").strip()
    username = os.getenv("HUB_SMTP_USERNAME", "").strip()
    password = os.getenv("HUB_SMTP_PASSWORD", "")
    if host.lower().endswith(("gmail.com", "googlemail.com")):
        password = "".join(password.split())        # Google shows app passwords as "abcd efgh ijkl mnop"
    sender = os.getenv("HUB_SMTP_FROM", "").strip() or (username if ADDRESS.match(username) else "")
    if sender and not ADDRESS.match(_bare(sender)):
        raise ValueError("HUB_SMTP_FROM must be an email address, optionally as 'Name <address>'")
    domains = tuple(d.strip().lower().lstrip("@") for d in os.getenv("HUB_SMTP_ALLOWED_DOMAINS", "").split(",") if d.strip())
    return SmtpSettings(
        host=host, port=port, username=username, password=password, sender=sender, security=security,
        timeout=max(5, min(120, int(os.getenv("HUB_SMTP_TIMEOUT_SECONDS", "20")))), allowed_domains=domains,
        public_url=os.getenv("HUB_PUBLIC_URL", os.getenv("AG07_PUBLIC_URL", "")).strip().rstrip("/"))


def _bare(address):
    match = re.search(r"<([^>]+)>", address)
    return (match.group(1) if match else address).strip()


# ---------------------------------------------------------------------------- routing configuration
def env_addresses(name):
    """A list of addresses from an environment variable: a JSON array (["a@x.com", "b@y.com"]) or comma / semicolon /
    space separated. Duplicates, invalid entries and addresses outside HUB_SMTP_ALLOWED_DOMAINS are ignored (logged once)."""
    raw = os.getenv(name, "").strip()
    items = None
    if raw.startswith("["):
        try:
            items = [str(item) for item in json.loads(raw)]
        except (ValueError, TypeError):
            items = None
    if items is None:
        items = re.split(r"[,;\s]+", raw.strip("[]"))
    domains = {d.strip().lower().lstrip("@") for d in os.getenv("HUB_SMTP_ALLOWED_DOMAINS", "").split(",") if d.strip()}
    found = []
    for item in items:
        address = item.strip().strip("'\"")
        if not address or address.lower() in {a.lower() for a in found}:
            continue
        if ADDRESS.match(address) and (not domains or address.rsplit("@", 1)[1].lower() in domains):
            found.append(address)
        elif (name, address) not in _warned:
            _warned.add((name, address))
            LOG.warning("%s: ignoring '%s' (not a valid address or outside HUB_SMTP_ALLOWED_DOMAINS)", name, address)
    return found


def env_all_to():
    """HUB_EMAIL_ALL_TO: the To line of the email sent for every notification."""
    return env_addresses("HUB_EMAIL_ALL_TO")


def env_all_cc():
    """HUB_EMAIL_ALL_CC: the Cc line of the email sent for every notification (people already on To are not repeated)."""
    to = {a.lower() for a in env_all_to()}
    return [a for a in env_addresses("HUB_EMAIL_ALL_CC") if a.lower() not in to]


_warned = set()


def routing(session):
    rows = {r.key: r.value for r in session.scalars(select(AgentConfiguration).where(AgentConfiguration.agent_id == CONFIG_AGENT))}
    routes = rows.get("routes") or {}
    return {"enabled": bool(rows.get("enabled", False)),
            "min_severity": rows.get("min_severity") if rows.get("min_severity") in SEVERITIES else "warning",
            "routes": {d: list(routes.get(d, [])) for d in DEPARTMENTS},
            "all_to": list(rows.get("all_to") or []), "all_to_env": env_all_to(), "all_cc_env": env_all_cc()}


def clean_addresses(addresses, allowed_domains=()):
    """Validate and de-duplicate one department's addresses. Raises ValueError with a readable message."""
    seen, cleaned = set(), []
    for raw in addresses:
        address = (raw or "").strip()
        if not address:
            continue
        if not ADDRESS.match(address) or len(address) > 254:
            raise ValueError(f"'{address}' is not a valid email address")
        domain = address.rsplit("@", 1)[1].lower()
        if allowed_domains and domain not in allowed_domains:
            raise ValueError(f"'{address}' is outside the allowed domains ({', '.join(allowed_domains)})")
        if address.lower() not in seen:
            seen.add(address.lower())
            cleaned.append(address)
    if len(cleaned) > MAX_ADDRESSES:
        raise ValueError(f"At most {MAX_ADDRESSES} addresses per department")
    return cleaned


def save_routing(session, *, enabled, min_severity, routes, smtp, all_to=None):
    if enabled and not smtp.configured:
        raise ValueError("Email cannot be switched on until HUB_SMTP_HOST and HUB_SMTP_FROM are set in the backend environment")
    if min_severity not in SEVERITIES:
        raise ValueError("Minimum severity must be info, warning or critical")
    unknown = set(routes) - set(DEPARTMENTS)
    if unknown:
        raise ValueError(f"Unknown department(s): {', '.join(sorted(unknown))}")
    cleaned = {d: clean_addresses(routes.get(d, []), smtp.allowed_domains) for d in DEPARTMENTS}
    everyone = clean_addresses(all_to or [], smtp.allowed_domains)
    old = routing(session)
    old.pop("all_to_env", None)
    old.pop("all_cc_env", None)
    for key, value in (("enabled", bool(enabled)), ("min_severity", min_severity), ("routes", cleaned), ("all_to", everyone)):
        row = session.query(AgentConfiguration).filter_by(agent_id=CONFIG_AGENT, key=key).first()
        if row:
            row.value = value
        else:
            session.add(AgentConfiguration(agent_id=CONFIG_AGENT, key=key, value=value))
    return old, {"enabled": bool(enabled), "min_severity": min_severity, "routes": cleaned, "all_to": everyone}


# ---------------------------------------------------------------------------- message content
def _one_line(text, limit):
    return re.sub(r"[\r\n\t]+", " ", text or "").strip()[:limit]


AGENT_NAMES = {"AG-06": "Maintenance Agent", "AG-07": "Quality Agent"}


def plain_names(text):
    """People read the agents' plain names in emails, not the internal codes (AG-06 -> Maintenance Agent)."""
    return re.sub(r"AG-0[67]", lambda m: AGENT_NAMES[m.group(0)], text or "")


def compose(notification, public_url=""):
    tags = notification.severity.upper() + (f" {notification.priority}" if notification.priority else "")
    title, body = plain_names(notification.title), plain_names(notification.body)
    subject = _one_line(f"{'[SIMULATED] ' if notification.is_simulated else ''}[Hub {tags}] {title}", 280)
    lines = [title, "", body, "",
             f"Severity: {notification.severity}" + (f" · Priority {notification.priority}" if notification.priority else ""),
             f"Raised by agent: {plain_names(notification.source_agent)}",
             f"Department inbox: {notification.recipient}"]
    if notification.ref_type or notification.ref_id:
        lines.append(f"Reference: {notification.ref_type or ''} {notification.ref_id or ''}".rstrip())
    if notification.created_at:
        lines.append(f"Raised at: {notification.created_at:%Y-%m-%d %H:%M} UTC")
    if public_url:
        lines.append(f"Open in the hub: {public_url}/#a-notifications")
    lines += ["", "--",
              "Automated notification from the Manufacturing AI Intelligence Hub.",
              "Agents only recommend and draft. They never start or stop machines, write to PLCs, close tickets,",
              "approve CAPA or release quality holds. A person reviews and decides in the hub."]
    if notification.is_simulated:
        lines.append("This message comes from simulated demo data.")
    return subject, "\n".join(lines)


def enqueue(session, notification):
    """Queue emails for a new notification: the department routing (if switched on and at or above the minimum
    severity), one email per event to the HUB_EMAIL_ALL_TO (To) / HUB_EMAIL_ALL_CC (Cc) people, and one copy per event
    to each address in the Settings "every notification" list. Returns the number of emails queued."""
    config = routing(session)
    severity = notification.severity if notification.severity in SEVERITIES else "info"
    addresses = []
    if config["enabled"] and SEVERITIES.index(severity) >= SEVERITIES.index(config["min_severity"]):
        addresses = config["routes"].get(notification.recipient, [])
    everyone = config["all_to"] if config["enabled"] else []
    group_to, group_cc = config["all_to_env"], config["all_cc_env"]
    if not addresses and not everyone and not group_to and not group_cc:
        return 0
    subject, body = compose(notification, os.getenv("HUB_PUBLIC_URL", os.getenv("AG07_PUBLIC_URL", "")).strip().rstrip("/"))
    queued = 0
    sent_to = set()
    for address in addresses:
        sent_to.add(address.lower())
        key = f"n{notification.id}:{address.lower()}"
        if session.scalar(select(EmailOutbox.id).where(EmailOutbox.dedupe_key == key)):
            continue
        session.add(EmailOutbox(dedupe_key=key, notification_id=notification.id, department=notification.recipient,
                                to_address=address, subject=subject, body=body, severity=notification.severity,
                                is_simulated=notification.is_simulated))
        queued += 1
    # One notification is stored per department ("<event>:<department>"): the copy goes out once per event.
    event = (notification.dedupe_key or f"n{notification.id}").rsplit(":", 1)[0][:200]
    to = [a for a in group_to if a.lower() not in sent_to]
    cc = [a for a in group_cc if a.lower() not in sent_to]
    if not to:                                       # nobody left on To: the Cc people become the recipients
        to, cc = cc, []
    if to:
        key = f"allgroup:{event}"
        sent_to.update(a.lower() for a in to + cc)
        if not session.scalar(select(EmailOutbox.id).where(EmailOutbox.dedupe_key == key)):
            session.add(EmailOutbox(dedupe_key=key, notification_id=notification.id, department="All notifications",
                                    to_address=to[0], to_addresses=", ".join(to), cc_addresses=", ".join(cc) or None,
                                    subject=subject, body=body, severity=notification.severity,
                                    is_simulated=notification.is_simulated))
            queued += 1
    for address in everyone:
        if address.lower() in sent_to:
            continue
        sent_to.add(address.lower())
        key = f"all:{event}:{address.lower()}"
        if session.scalar(select(EmailOutbox.id).where(EmailOutbox.dedupe_key == key)):
            continue
        session.add(EmailOutbox(dedupe_key=key, notification_id=notification.id, department="All notifications",
                                to_address=address, subject=subject, body=body, severity=notification.severity,
                                is_simulated=notification.is_simulated))
        queued += 1
    if queued:
        notification.delivery_status = f"In-app + email queued ({queued})"
    return queued


def queue_test(session, smtp, address, requested_by):
    """A test email to one address, sent by the dispatcher like any other (and recorded in the outbox)."""
    if not smtp.configured:
        raise ValueError("SMTP is not configured: set HUB_SMTP_HOST and HUB_SMTP_FROM in the backend environment")
    address = clean_addresses([address], smtp.allowed_domains)
    if not address:
        raise ValueError("Enter an email address")
    now = utcnow()
    row = EmailOutbox(dedupe_key=f"test:{now.timestamp()}:{address[0].lower()}", to_address=address[0], is_test=True,
                      subject="[Hub] Test email from the Manufacturing AI Intelligence Hub", severity="info",
                      requested_by=requested_by,
                      body=("This is a test email from the Manufacturing AI Intelligence Hub.\n\n"
                            f"Requested by {requested_by} at {now:%Y-%m-%d %H:%M} UTC.\n"
                            f"SMTP server: {smtp.host}:{smtp.port} ({smtp.security}).\n\n"
                            "If you received this, department notifications can be delivered by email."))
    session.add(row)
    session.flush()
    return row


# ---------------------------------------------------------------------------- sending
def send_message(smtp, to_address, subject, body, cc=None):
    """Send one email. ``to_address`` may hold several addresses separated by commas; ``cc`` likewise."""
    message = EmailMessage()
    message["From"] = smtp.sender
    message["To"] = to_address
    if cc:
        message["Cc"] = cc
    message["Subject"] = subject
    message["Date"] = formatdate(localtime=False)
    message["Message-ID"] = make_msgid(domain=_bare(smtp.sender).rsplit("@", 1)[-1])
    message["Auto-Submitted"] = "auto-generated"
    message.set_content(body)
    context = ssl.create_default_context()
    if smtp.security == "ssl":
        client = smtplib.SMTP_SSL(smtp.host, smtp.port, timeout=smtp.timeout, context=context)
    else:
        client = smtplib.SMTP(smtp.host, smtp.port, timeout=smtp.timeout)
    with client:
        client.ehlo()
        if smtp.security == "starttls":
            client.starttls(context=context)
            client.ehlo()
        if smtp.username:
            client.login(smtp.username, smtp.password)
        client.send_message(message)


def _error_text(exc, smtp):
    text = f"{type(exc).__name__}: {exc}"
    if smtp.password:
        text = text.replace(smtp.password, "***")
    return text[:500]


def dispatch(hub, owner="api", limit=25, only_id=None):
    """Send due emails. Safe to run from several processes: each row is claimed with a conditional update."""
    smtp = hub.smtp
    if not smtp.configured:
        return {"sent": 0, "failed": 0, "retrying": 0, "skipped": "SMTP not configured"}
    now = utcnow()
    with hub.db.session() as session:
        session.execute(update(EmailOutbox).where(EmailOutbox.status == "Sending", EmailOutbox.next_attempt_at < now - timedelta(minutes=10))
                        .values(status="Pending"))                                     # a crashed sender's claim
        session.execute(update(EmailOutbox).where(EmailOutbox.status == "Pending", EmailOutbox.created_at < now - PENDING_TTL)
                        .values(status="Expired", last_error="Not delivered within 24 hours; expired instead of sending late"))
        query = select(EmailOutbox.id).where(EmailOutbox.status == "Pending", EmailOutbox.next_attempt_at <= now)
        if only_id is not None:
            query = query.where(EmailOutbox.id == only_id)
        candidates = session.scalars(query.order_by(EmailOutbox.id).limit(limit)).all()
        claimed = []
        for row_id in candidates:
            result = session.execute(update(EmailOutbox).where(EmailOutbox.id == row_id, EmailOutbox.status == "Pending")
                                     .values(status="Sending", claimed_by=owner, attempts=EmailOutbox.attempts + 1, next_attempt_at=now))
            if result.rowcount:
                claimed.append(row_id)
    counts = {"sent": 0, "failed": 0, "retrying": 0}
    for row_id in claimed:
        # Read the message, then talk to the SMTP server with NO database transaction open: a slow server (Gmail takes
        # seconds per email) must not hold the SQLite write lock and block people saving forms meanwhile.
        with hub.db.session(readonly=True) as session:
            row = session.get(EmailOutbox, row_id)
            message = (row.to_addresses or row.to_address, row.subject, row.body, row.cc_addresses)
        error = None
        try:
            send_message(smtp, *message[:3], cc=message[3])
        except Exception as exc:                                                         # network, auth, refused recipient
            error = exc
        with hub.db.session() as session:
            row = session.get(EmailOutbox, row_id)
            if error is None:
                row.status, row.sent_at, row.last_error = "Sent", utcnow(), None
                counts["sent"] += 1
            else:
                exc = error
                row.last_error = _error_text(exc, smtp)
                if row.attempts >= MAX_ATTEMPTS or row.is_test:
                    row.status = "Failed"
                    counts["failed"] += 1
                    session.add(AuditLog(actor="system", action="email.failed", target=row.to_address, allowed=True,
                                         details={"outbox_id": row.id, "subject": row.subject, "error": row.last_error,
                                                  "attempts": row.attempts}))
                    LOG.warning("Email %s to %s failed permanently: %s", row.id, row.to_address, row.last_error)
                else:
                    row.status = "Pending"
                    row.next_attempt_at = utcnow() + timedelta(seconds=min(1800, 30 * 2 ** row.attempts))
                    counts["retrying"] += 1
    return counts
