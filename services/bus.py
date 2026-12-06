"""Persistent, idempotent, loop-safe event bus plus notification and execution-log helpers.

* Every event has a unique ``event_id`` and a unique ``dedupe_key``: publishing the same fact twice
  (retry, restart, duplicate sensor burst) is a no-op.
* ``hop`` counts how many agent-to-agent handoffs led to the event. Events beyond MAX_HOPS are stored
  as ``skipped`` and never delivered, so two agents can never ping-pong forever.
* Targeted events are processed by the target agent's worker; failures retry with backoff, then go ``dead``.
"""
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from services import mailer
from services.db import iso, utcnow
from services.models import Agent, AgentEvent, AgentExecutionLog, Notification

MAX_HOPS = 4
MAX_EVENT_ATTEMPTS = 5

EVENT_TYPES = {
    "inspection.created", "quality.spike.detected", "quality.correlation.requested", "quality.capa.drafted",
    "quality.hold.detected", "machine.status.updated", "machine.abnormal", "machine.down",
    "maintenance.ticket.drafted", "maintenance.ticket.closed", "maintenance.correlation.completed",
    "incident.created", "notification.created",
    # outbound to external departments (Production, Master, Logistics, Procurement, Sales) - read via the event feed
    "maintenance.underperforming.reported", "quality.hold.released", "quality.supplier.flagged", "quality.complaint.status",
    # records entered by people in the hub (source "HUB"), processed by AG-06
    "machine.reading.recorded", "machine.readings.imported", "machine.breakdown.reported", "maintenance.repair.updated",
    "maintenance.activity.recorded", "maintenance.alert.reviewed", "machine.returned_to_service",
}

# Broadcast subscriptions: event_type -> agent ids that read it from the shared log with their own cursor.
# Publishing a subscribed type wakes the subscribers so they react within seconds, not at the next cycle.
_subscribers = {}


def subscribe(agent_id, event_types):
    for event_type in event_types:
        _subscribers.setdefault(event_type, set()).add(agent_id)

# Wake callbacks registered by in-process workers: agent_id -> callable
_wakers = {}


def register_waker(agent_id, callback):
    _wakers[agent_id] = callback


def wake(agent_id):
    callback = _wakers.get(agent_id)
    if callback:
        callback()


def new_correlation_id():
    return uuid4().hex


def publish(session, event_type, source, *, dedupe_key, correlation_id, target=None, hop=0, causation_id=None,
            machine_id=None, batch_id=None, product_id=None, work_order_id=None, window=(None, None),
            payload=None, evidence_refs=(), is_simulated=False):
    if event_type not in EVENT_TYPES:
        raise ValueError(f"Unknown event type {event_type}")
    if session.scalar(select(AgentEvent.id).where(AgentEvent.dedupe_key == dedupe_key)):
        return None
    status = "pending" if target else "processed"
    error = None
    if hop > MAX_HOPS:
        status, error = "skipped", f"Hop limit {MAX_HOPS} reached; delivery suppressed to prevent an agent loop"
    event = AgentEvent(
        event_id=uuid4().hex, dedupe_key=dedupe_key, event_type=event_type, source_agent=source,
        target_agent=target, correlation_id=correlation_id, causation_id=causation_id, hop=hop,
        machine_id=machine_id, batch_id=batch_id, product_id=product_id, work_order_id=work_order_id,
        production_start=window[0], production_end=window[1], payload=payload or {},
        evidence_refs=list(evidence_refs), status=status, error=error, is_simulated=is_simulated,
        processed_at=None if status == "pending" else utcnow(),
    )
    try:
        with session.begin_nested():
            session.add(event)
            session.flush()
    except IntegrityError:
        return None
    wake_set = session.info.setdefault("wake", set())
    if status == "pending":
        wake_set.add(target)
    if status != "skipped":
        wake_set.update(a for a in _subscribers.get(event_type, ()) if a != source)
    return event


def wake_after_commit(session):
    for agent_id in session.info.pop("wake", set()):
        wake(agent_id)


def claim(session, agent_id, limit=25):
    now = utcnow()
    events = session.scalars(
        select(AgentEvent).where(AgentEvent.target_agent == agent_id, AgentEvent.status.in_(["pending", "failed"]),
                                 AgentEvent.next_attempt_at <= now).order_by(AgentEvent.id).limit(limit)
    ).all()
    for event in events:
        event.status = "processing"
        event.attempts += 1
    return [event.id for event in events]


def finish(event, error=None):
    if error is None:
        event.status, event.error, event.processed_at = "processed", None, utcnow()
        return
    event.error = error[:2000]
    if event.attempts >= MAX_EVENT_ATTEMPTS:
        event.status = "dead"
    else:
        event.status = "failed"
        event.next_attempt_at = utcnow() + timedelta(seconds=min(300, 5 * 2 ** event.attempts))


def log(session, agent_id, run_id, step, message, *, level="info", correlation_id=None, **refs):
    session.add(AgentExecutionLog(agent_id=agent_id, run_id=run_id, step=step, message=message, level=level,
                                  correlation_id=correlation_id, refs=refs))


def bump(session, agent_id, key, amount=1):
    agent = session.get(Agent, agent_id)
    if agent:
        counters = dict(agent.counters or {})
        counters[key] = counters.get(key, 0) + amount
        agent.counters = counters


def notify(session, recipients, title, body, *, source, dedupe_key, severity="info", priority=None,
           ref_type=None, ref_id=None, correlation_id=None, is_simulated=False):
    created = 0
    for recipient in recipients:
        key = f"{dedupe_key}:{recipient}"
        if session.scalar(select(Notification.id).where(Notification.dedupe_key == key)):
            continue
        try:
            with session.begin_nested():
                notification = Notification(dedupe_key=key, recipient=recipient, title=title, body=body, severity=severity,
                                            priority=priority, source_agent=source, ref_type=ref_type, ref_id=ref_id,
                                            correlation_id=correlation_id, is_simulated=is_simulated)
                session.add(notification)
                session.flush()
                mailer.enqueue(session, notification)      # email copy per the department routing (if switched on)
                session.flush()
        except IntegrityError:
            continue
        created += 1
    if created:
        publish(session, "notification.created", source, dedupe_key=f"notification:{dedupe_key}",
                correlation_id=correlation_id or new_correlation_id(), payload={
                    "title": title, "recipients": list(recipients), "severity": severity, "priority": priority,
                    "ref_type": ref_type, "ref_id": ref_id}, is_simulated=is_simulated)
        bump(session, source, "notifications_sent", created)
    return created


def event_dict(event):
    return {
        "id": event.id, "event_id": event.event_id, "type": event.event_type, "event_type": event.event_type, "source_agent": event.source_agent,
        "target_agent": event.target_agent, "correlation_id": event.correlation_id, "causation_id": event.causation_id,
        "hop": event.hop, "machine_id": event.machine_id, "batch_id": event.batch_id, "product_id": event.product_id,
        "work_order_id": event.work_order_id, "production_start": iso(event.production_start),
        "production_end": iso(event.production_end), "payload": event.payload, "evidence_refs": event.evidence_refs,
        "status": event.status, "attempts": event.attempts, "error": event.error, "is_simulated": event.is_simulated,
        "created_at": iso(event.created_at), "processed_at": iso(event.processed_at),
    }
