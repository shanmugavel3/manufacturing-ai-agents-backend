"""Independent background workers.

Each agent runs in its own worker with its own lease row in ``agents``. A worker:
* runs a full monitoring cycle every ``HUB_POLL_SECONDS`` (default 60 s);
* runs immediately when woken (new events, P1 machine failures, new inspection lots, Run Now);
* processes its event inbox and job queue every ``HUB_EVENT_POLL_SECONDS``;
* survives its own failures (logged, counted, retried next cycle) without affecting the other agents.

The lease makes it safe to run workers inside the API process and/or a separate worker process:
only the lease holder executes, so restarts and duplicates never double-process.
"""
from datetime import timedelta
import logging
import os
import socket
from threading import Event, Thread
import time
from uuid import uuid4

from sqlalchemy import func, or_, select, update

from services import bus, mailer
from services.db import utcnow
from services.models import Agent, AgentEvent, AutomationJob

LOG = logging.getLogger("hub.workers")
LEASE_SECONDS = 30


def acquire_lease(session, agent_id, owner):
    now = utcnow()
    result = session.execute(update(Agent).where(
        Agent.id == agent_id, or_(Agent.lease_until.is_(None), Agent.lease_until < now, Agent.lease_owner == owner))
        .values(lease_owner=owner, lease_until=now + timedelta(seconds=LEASE_SECONDS)))
    return result.rowcount == 1


def has_work(session, agent_id):
    now = utcnow()
    events = session.scalar(select(func.count()).select_from(AgentEvent).where(
        AgentEvent.target_agent == agent_id, AgentEvent.status.in_(["pending", "failed"]), AgentEvent.next_attempt_at <= now))
    jobs = session.scalar(select(func.count()).select_from(AutomationJob).where(
        AutomationJob.agent_id == agent_id, AutomationJob.status == "queued", AutomationJob.run_after <= now))
    return bool(events or jobs)


def execute(hub, agent_id, trigger, full=True):
    """Run one agent cycle and record it. Used by in-API threads and the external worker process."""
    run_id = uuid4().hex
    with hub.db.session() as session:
        agent = session.get(Agent, agent_id)
        agent.current_task = f"{'Monitoring cycle' if full else 'Processing events'} ({trigger})"
        agent.run_requested = False
    started = time.monotonic()
    try:
        summary = hub.agents[agent_id].run_cycle(run_id, full=full)
        with hub.db.session() as session:
            agent = session.get(Agent, agent_id)
            agent.last_run_at = utcnow()
            if full:
                agent.next_run_at = utcnow() + timedelta(seconds=hub.settings.poll_seconds)
            agent.last_error = None
            agent.status = "Paused" if agent.paused else "Running"
        return {"run_id": run_id, "status": "Completed", "seconds": round(time.monotonic() - started, 2), **summary}
    except Exception as exc:  # isolated: one agent's failure never stops the other
        LOG.exception("%s cycle failed", agent_id)
        with hub.db.session() as session:
            agent = session.get(Agent, agent_id)
            agent.last_error = f"{type(exc).__name__}: {exc}"[:2000]
            agent.status = "Error"
            agent.next_run_at = utcnow() + timedelta(seconds=min(30, hub.settings.poll_seconds))
            bus.bump(session, agent_id, "failed_tasks")
            bus.log(session, agent_id, run_id, "error", f"Cycle failed: {type(exc).__name__}: {exc}; retry scheduled",
                    level="error")
        return {"run_id": run_id, "status": "Error", "error": str(exc)}
    finally:
        with hub.db.session() as session:
            agent = session.get(Agent, agent_id)
            agent.current_task = None


class AgentWorker(Thread):
    def __init__(self, hub, agent_id, owner):
        super().__init__(name=f"hub-{agent_id}", daemon=True)
        self.hub, self.agent_id, self.owner = hub, agent_id, owner
        self.stopping, self.woken = Event(), Event()
        bus.register_waker(agent_id, self.woken.set)

    def step(self):
        now = utcnow()
        with self.hub.db.session() as session:
            if not acquire_lease(session, self.agent_id, self.owner):
                return
            agent = session.get(Agent, self.agent_id)
            forced, paused = agent.run_requested, agent.paused
            due = not paused and (agent.next_run_at is None or now >= agent.next_run_at)
            backlog = getattr(self.hub.agents[self.agent_id], "backlog", None)
            pending = not paused and (has_work(session, self.agent_id) or bool(backlog and backlog(session)))
        woken = self.woken.is_set()
        self.woken.clear()
        if forced:
            execute(self.hub, self.agent_id, "manual")
        elif due:
            execute(self.hub, self.agent_id, "scheduled")
        elif woken and not paused:
            execute(self.hub, self.agent_id, "event")
        elif pending:
            execute(self.hub, self.agent_id, "event", full=False)

    def run(self):
        while not self.stopping.is_set():
            try:
                self.step()
            except Exception:
                LOG.exception("%s worker step failed", self.agent_id)
            self.woken.wait(self.hub.settings.event_poll_seconds)

    def stop(self):
        self.stopping.set()
        self.woken.set()
        with self.hub.db.session() as session:
            session.execute(update(Agent).where(Agent.id == self.agent_id, Agent.lease_owner == self.owner)
                            .values(lease_owner=None, lease_until=None))


class SimulatorWorker(Thread):
    def __init__(self, hub):
        super().__init__(name="hub-simulator", daemon=True)
        self.hub = hub
        self.stopping = Event()

    def run(self):
        next_tick = 0.0
        while not self.stopping.is_set():
            try:
                if time.monotonic() >= next_tick:
                    self.hub.simulator.tick()
                    next_tick = time.monotonic() + self.hub.settings.simulator_seconds
                else:
                    self.hub.simulator._advance_pending()
            except Exception:
                LOG.exception("Simulator tick failed")
            self.stopping.wait(3)

    def stop(self):
        self.stopping.set()


class EmailWorker(Thread):
    """Sends queued notification emails. Idle (no network) while SMTP is not configured."""
    def __init__(self, hub, owner):
        super().__init__(name="hub-email", daemon=True)
        self.hub = hub
        self.owner = owner
        self.stopping = Event()

    def run(self):
        while not self.stopping.is_set():
            try:
                if self.hub.smtp.configured:
                    mailer.dispatch(self.hub, owner=self.owner)
            except Exception:
                LOG.exception("Email dispatch failed")
            self.stopping.wait(10)

    def stop(self):
        self.stopping.set()


class WorkerSet:
    def __init__(self, hub):
        owner = f"{socket.gethostname()}:{os.getpid()}:{uuid4().hex[:6]}"
        self.agents = [AgentWorker(hub, agent_id, owner) for agent_id in hub.agents]
        self.simulator = SimulatorWorker(hub) if hub.settings.demo and hub.settings.simulator_autostart else None
        self.email = EmailWorker(hub, owner)

    def start(self):
        for worker in self.agents:
            worker.start()
        self.email.start()
        if self.simulator:
            self.simulator.start()

    def stop(self):
        for worker in self.agents:
            worker.stop()
        self.email.stop()
        if self.simulator:
            self.simulator.stop()
        for worker in self.agents + [self.email] + ([self.simulator] if self.simulator else []):
            worker.join(timeout=10)


def control_agent(hub, agent_id, action):
    with hub.db.session() as session:
        agent = session.get(Agent, agent_id)
        if action in {"start", "resume"}:
            agent.paused, agent.status, agent.last_error = False, "Running", None
            agent.next_run_at = None
        elif action == "pause":
            agent.paused, agent.status = True, "Paused"
        elif action == "run-now":
            agent.run_requested = True
        bus.log(session, agent_id, "control", "control", f"Agent control: {action}")
    if agent_id == "AG-07" and hub.ag07_automation is not None:
        # keep the original AG-07 worker in step with the hub's AG-07 controls
        hub.ag07_automation.control({"run-now": "run-now"}.get(action, action))
    bus.wake(agent_id)
