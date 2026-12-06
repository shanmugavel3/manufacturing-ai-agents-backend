"""Role-based access control, human-approval guardrails and the audit trail."""
from dataclasses import dataclass
from hashlib import sha256

from services.models import AuditLog, Role, User

PERMISSIONS = {
    "view": "Read plant, quality and maintenance data",
    "view.complaints": "Read complaint status (Sales sees a filtered view)",
    "agent.control.AG-06": "Start, pause, resume and run AG-06",
    "agent.control.AG-07": "Start, pause, resume and run AG-07",
    "supplier.review": "Mark AG-07 supplier quality flags as reviewed (Procurement)",
    "capa.review": "Approve or reject AI-drafted CAPA records",
    "capa.edit": "Edit CAPA drafts",
    "ticket.review": "Approve or reject maintenance ticket drafts",
    "ticket.progress": "Record repair progress",
    "ticket.close": "Close a maintenance ticket after repair verification",
    "pm.review": "Approve or reject preventive maintenance recommendations",
    "incident.review": "Confirm or reject proposed quality-maintenance correlations",
    "machine.availability": "Return a repaired machine to service (blocked while CMMS tickets are open)",
    "notifications.read": "Mark notifications read",
    "simulator.control": "Run the demo simulator",
    "data.ingest": "Push MES / MQTT / CMMS / QMS records",
    "machine.manage": "Add, edit and deactivate machines in the machine master",
    "threshold.edit": "Change machine-specific AG-06 thresholds (history kept)",
    "data.manual": "Record machine readings, import reading files and report abnormalities",
    "breakdown.report": "Report a machine breakdown",
    "maintenance.record": "Record a maintenance activity",
    "alert.review": "Review AG-06 alerts (true alert, false alarm, investigate)",
    "rts.request": "Request return to service after a repair",
    "settings.edit": "Edit agent configuration and thresholds",
    "users.manage": "Manage users",
    "audit.view": "Read the audit trail",
}

# Actions no role and no agent may perform. They exist only so attempts are refused and audited.
FORBIDDEN_ACTIONS = {
    "machine.start": "Agents and the hub never start machines",
    "machine.stop": "Agents and the hub never stop machines",
    "plc.write": "Industrial OT access is read-only; PLC writes are not supported",
    "hold.release": "Quality holds are released only by an authorized Quality Manager in AP-QHOLD",
    "capa.auto_approve": "CAPA records require human review",
    "ticket.auto_close": "Maintenance tickets are never closed automatically",
    "technician.assign": "Final technician assignment is a supervisor decision outside the hub",
    "specification.change": "Specifications are owned by Quality engineering",
    "dispatch.override": "Batches ship only when QMS clearance says CLEARED; no one overrides it in the hub",
    "workorder.reschedule": "Work orders are rescheduled by a planner in MES, never by an agent",
    "supplier.block": "Supplier status and purchase orders are changed only by Procurement in ERP",
    "customer.send": "Customer messages are sent by a person from the CRM or email, never by an agent",
}

ROLES = {
    "administrator": ("Administrator", "Administration", [
        "view", "view.complaints", "agent.control.AG-06", "agent.control.AG-07", "simulator.control", "data.ingest", "settings.edit", "users.manage",
        "audit.view", "notifications.read", "machine.manage", "threshold.edit", "data.manual", "breakdown.report",
        "maintenance.record"]),
    "quality_engineer": ("Quality Engineer", "Quality", ["view", "view.complaints", "capa.edit", "notifications.read"]),
    "quality_manager": ("Quality Manager", "Quality", [
        "view", "view.complaints", "capa.edit", "capa.review", "incident.review", "agent.control.AG-07",
        "audit.view", "notifications.read"]),
    "maintenance_engineer": ("Maintenance Engineer", "Maintenance", [
        "view", "ticket.progress", "notifications.read", "data.manual", "breakdown.report", "maintenance.record", "rts.request"]),
    "maintenance_supervisor": ("Maintenance Supervisor", "Maintenance", [
        "view", "ticket.progress", "ticket.review", "ticket.close", "pm.review", "incident.review",
        "machine.availability", "agent.control.AG-06", "audit.view", "notifications.read", "machine.manage", "data.manual",
        "threshold.edit", "breakdown.report", "maintenance.record", "alert.review", "rts.request"]),
    "production_manager": ("Production Manager", "Production", [
        "view", "view.complaints", "notifications.read", "data.manual", "breakdown.report"]),
    "operator": ("Machine Operator", "Production", ["view", "notifications.read", "data.manual", "breakdown.report"]),
    "management": ("Management", "Management", [
        "view", "view.complaints", "audit.view", "notifications.read"]),
    "logistics": ("Logistics Coordinator", "Logistics", ["view", "notifications.read"]),
    "procurement": ("Procurement Buyer", "Procurement", [
        "view", "supplier.review", "notifications.read"]),
    "sales": ("Sales", "Sales", ["view.complaints",
                                 "notifications.read"]),
}

DEMO_USERS = [
    ("admin", "Asha Raman", "administrator"),
    ("q.engineer", "Vikram Iyer", "quality_engineer"),
    ("q.manager", "Meera Nair", "quality_manager"),
    ("m.engineer", "Karthik Selvan", "maintenance_engineer"),
    ("m.supervisor", "Priya Das", "maintenance_supervisor"),
    ("production", "Rahul Menon", "production_manager"),
    ("operator", "Lakshmi Prasad", "operator"),
    ("management", "Sunita Rao", "management"),
    ("sales", "Arjun Pillai", "sales"),
    ("logistics", "Deepa Krishnan", "logistics"),
    ("procurement", "Naveen Kumar", "procurement"),
]

# Department groups that receive notifications, keyed by role
ROLE_INBOX = {
    "administrator": None, "quality_engineer": "Quality", "quality_manager": "Quality",
    "maintenance_engineer": "Maintenance", "maintenance_supervisor": "Maintenance",
    "production_manager": "Production", "operator": "Production", "management": "Management", "sales": "Sales",
    "logistics": "Logistics", "procurement": "Procurement",
}


def token_hash(token: str) -> str:
    return sha256(token.encode()).hexdigest()


def demo_token(username: str) -> str:
    return f"demo-{username}"


@dataclass(frozen=True)
class Principal:
    username: str
    role: str
    permissions: frozenset
    full_name: str = ""

    def can(self, permission):
        return permission in self.permissions


ANONYMOUS_VIEWER = Principal("anonymous-viewer", "management", frozenset({"view", "view.complaints"}), "Read-only viewer")
SYSTEM = {agent: Principal(agent, "agent", frozenset())
          for agent in ("AG-06", "AG-07")}


def audit(session, actor, action, target=None, *, allowed=True, role=None, **details):
    session.add(AuditLog(actor=actor, actor_role=role, action=action, target=target, allowed=allowed, details=details))


def seed_security(session, settings):
    from services.models import Department
    for role_id, (name, department, permissions) in ROLES.items():
        if not session.get(Department, department):
            session.add(Department(id=department, name=department))
        role = session.get(Role, role_id)
        if role:
            role.permissions = permissions
        else:
            session.add(Role(id=role_id, name=name, permissions=permissions))
    session.flush()
    if settings.demo:
        for username, full_name, role_id in DEMO_USERS:
            if not session.query(User).filter_by(username=username).first():
                session.add(User(username=username, full_name=full_name, role_id=role_id,
                                 department_id=ROLES[role_id][1], token_hash=token_hash(demo_token(username)),
                                 is_demo=True))
    if settings.admin_token and not session.query(User).filter_by(token_hash=token_hash(settings.admin_token)).first():
        existing = session.query(User).filter_by(username="hub-admin").first()
        if existing:
            existing.token_hash = token_hash(settings.admin_token)
        else:
            session.add(User(username="hub-admin", full_name="Hub Administrator", role_id="administrator",
                             department_id="Administration", token_hash=token_hash(settings.admin_token)))


def resolve(session, token):
    if not token:
        return None
    user = session.query(User).filter_by(token_hash=token_hash(token), active=True).first()
    if not user:
        return None
    role = session.get(Role, user.role_id)
    return Principal(user.username, user.role_id, frozenset(role.permissions if role else []), user.full_name)
