"""Static sign-in (registered on the hub router, ``/api/hub``).

The person picks their role on the sign-in page and types a fixed password. Passwords are static: by default
``<username>@123`` for each built-in user, or set your own with the environment variable
``HUB_STATIC_PASSWORDS="admin:Secret1,m.supervisor:Secret2"`` (never sent to the browser). A successful sign-in returns
the user's hub token, so every permission check stays on the server exactly as before. Five wrong passwords lock the
user for 2 minutes. Every attempt is audited.
"""
import hmac
import os
import threading
import time

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from routes.hub import hub_of, router
from services.models import User
from services.security import DEMO_USERS, ROLES, audit, demo_token

MAX_FAILURES = 5
LOCK_SECONDS = 120
_failures: dict[str, tuple[int, float]] = {}
_lock = threading.Lock()

ROLE_HELP = {
    "administrator": "Everything: users, settings, agents and all pages",
    "maintenance_supervisor": "Approve tickets and maintenance, review alerts, return machines to service",
    "maintenance_engineer": "Record readings, repairs and maintenance work",
    "operator": "Record machine readings and report breakdowns",
    "production_manager": "Machine status, production impact and quality clearance",
    "quality_engineer": "Inspections, rejection spikes and CAPA drafts",
    "quality_manager": "Approve CAPA and quality decisions",
    "management": "Read-only view of the whole plant",
    "logistics": "Dispatch clearance (cleared / not cleared)",
    "procurement": "Supplier quality",
    "sales": "Customer complaint status",
}


def static_passwords():
    configured = {}
    for item in os.environ.get("HUB_STATIC_PASSWORDS", "").split(","):
        username, _, password = item.strip().partition(":")
        if username and password:
            configured[username.strip()] = password.strip()
    return configured


def expected_password(username):
    return static_passwords().get(username) or f"{username}@123"


def login_enabled(hub):
    return bool(hub.settings.demo)


@router.get("/login/roles")
def login_roles(request: Request):
    """Public: the roles and people shown on the sign-in page (no tokens, no passwords)."""
    hub = hub_of(request)
    if not login_enabled(hub):
        return {"enabled": False, "users": []}
    with hub.db.session(readonly=True) as session:
        active = {u.username for u in session.query(User).filter(User.active.is_(True), User.is_demo.is_(True)).all()}
    users = [{"username": u, "full_name": n, "role": r, "role_name": ROLES[r][0], "department": ROLES[r][1],
              "help": ROLE_HELP.get(r, "")} for u, n, r in DEMO_USERS if u in active]
    return {"enabled": True, "users": users, "default_passwords": not static_passwords(),
            "password_hint": "Password: your username followed by @123 (for example admin@123)" if not static_passwords() else None}


class LoginIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    username: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=1, max_length=200)


@router.post("/login")
def login(body: LoginIn, request: Request):
    hub = hub_of(request)
    if not login_enabled(hub):
        raise HTTPException(404, "Static sign-in is available in demo mode only; use your access token")
    username = body.username.lower()
    now = time.monotonic()
    with _lock:
        count, until = _failures.get(username, (0, 0.0))
        if until > now:
            raise HTTPException(429, f"Too many wrong passwords. Try again in {int(until - now) + 1} seconds.")
    with hub.db.session() as session:
        user = session.query(User).filter_by(username=username, active=True, is_demo=True).first()
        ok = user is not None and hmac.compare_digest(body.password.encode(), expected_password(username).encode())
        if not ok:      # audit committed by this block before the error is raised below
            with _lock:
                count = _failures.get(username, (0, 0.0))[0] + 1
                _failures[username] = (0, now + LOCK_SECONDS) if count >= MAX_FAILURES else (count, 0.0)
            audit(session, username[:80], "auth.login", username[:160], allowed=False, reason="wrong username or password")
    if not ok:
        raise HTTPException(401, "Wrong username or password")
    with hub.db.session() as session:
        user = session.query(User).filter_by(username=username).first()
        with _lock:
            _failures.pop(username, None)
        audit(session, user.username, "auth.login", user.username, role=user.role_id)
        return {"token": demo_token(user.username), "username": user.username, "full_name": user.full_name,
                "role": user.role_id, "role_name": ROLES[user.role_id][0]}


@router.post("/logout")
def logout(request: Request):
    hub = hub_of(request)
    from routes.hub import bearer
    from services.security import resolve
    with hub.db.session() as session:
        user = resolve(session, bearer(request))
        if user:
            audit(session, user.username, "auth.logout", user.username, role=user.role)
    return {"ok": True}
