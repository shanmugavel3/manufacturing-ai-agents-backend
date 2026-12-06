"""Hub runtime: database, agents, simulator, persistent job queue and worker lifecycle."""
from datetime import timedelta
import logging

from sqlalchemy import select, update

from services import bus
from config import load_settings
from services.db import Database, iso, parse_time, utcnow
from services.llm import LLMUnavailable, RulesProvider, build_provider
from services.mailer import load_smtp
from agents.maintenance_agent import MaintenanceAgent, machine_evidence
from services.migrations import migrate
from services.models import AutomationJob, Inspection
from agents.quality_agent import QualityAgent
from services.security import seed_security
from services.seed import seed_agents, seed_demo_plant
from services.simulator import Simulator

LOG = logging.getLogger("hub")


class Hub:
    def __init__(self, settings=None, quality_service=None, *, simulator_seed=None):
        self.settings = settings or load_settings()
        self.db = Database(self.settings.database_url)
        migrate(self.db)
        with self.db.session() as session:
            seed_security(session, self.settings)
            seed_agents(session)
            if self.settings.demo:
                seed_demo_plant(session)
        self.quality_service = quality_service
        self.smtp = load_smtp()                 # SMTP settings from the environment only
        self.llm = build_provider(self.settings)
        self.rules = RulesProvider()
        self.maintenance = MaintenanceAgent(self)
        self.quality = QualityAgent(self)
        # Exactly two internal AI agents. Production, Master, Logistics, Procurement and Sales are external
        # departments reached through events, notifications and the integration endpoints.
        self.agents = {"AG-06": self.maintenance, "AG-07": self.quality}
        self.simulator = Simulator(self, seed=simulator_seed)
        self.ag07_automation = None      # existing AG-07 Automation (set by the API layer)
        self.ag07_wake = None
        self.workers = None

    # ------------------------------------------------------------------ wake helpers
    def refresh_and_wake(self, agent_id):
        bus.wake(agent_id)

    def wake_quality(self):
        bus.wake("AG-07")
        if self.ag07_wake:
            self.ag07_wake()

    # ------------------------------------------------------------------ read-only tools shared with the LLM layer
    def read_machine_history(self, machine_id, start, end):
        with self.db.session(readonly=True) as session:
            return machine_evidence(session, machine_id, parse_time(start), parse_time(end))

    def read_inspection_history(self, product_id, stage=None, days=28):
        days = max(1, min(int(days or 28), 90))
        with self.db.session(readonly=True) as session:
            query = select(Inspection).where(Inspection.product_id == product_id,
                                             Inspection.inspected_at >= utcnow() - timedelta(days=days))
            if stage:
                query = query.where(Inspection.stage == stage)
            rows = session.scalars(query.order_by(Inspection.inspected_at.desc()).limit(60)).all()
            return [{"lot": r.lot_id, "batch": r.batch_id, "machine": r.machine_id, "shift": r.shift, "stage": r.stage,
                     "inspected": r.inspected, "rejected": r.rejected, "rate_pct": round(r.rejection_rate, 2),
                     "baseline_pct": r.baseline_rate, "defects": r.defect_codes, "at": iso(r.inspected_at)} for r in rows]

    # ------------------------------------------------------------------ persistent job queue
    def queue_job(self, session, agent_id, kind, key, payload, max_attempts=4):
        if session.scalar(select(AutomationJob.id).where(AutomationJob.job_key == key)):
            return None
        job = AutomationJob(job_key=key, agent_id=agent_id, kind=kind, payload=payload, max_attempts=max_attempts)
        session.add(job)
        session.info.setdefault("wake", set()).add(agent_id)
        return job

    def run_jobs(self, agent_id, run_id, limit=10):
        """Run due jobs. Model failures retry with backoff; after the last attempt the deterministic
        rules output is stored and labelled as a fallback, so a failure never blocks the workflow."""
        agent = self.agents[agent_id]
        now = utcnow()
        with self.db.session() as session:
            # jobs left 'running' by a crashed process are re-queued (idempotent handlers)
            session.execute(update(AutomationJob).where(AutomationJob.agent_id == agent_id, AutomationJob.status == "running",
                                                        AutomationJob.run_after < now - timedelta(minutes=10))
                            .values(status="queued"))
            ids = [job.id for job in session.scalars(select(AutomationJob).where(
                AutomationJob.agent_id == agent_id, AutomationJob.status == "queued", AutomationJob.run_after <= now)
                .order_by(AutomationJob.id).limit(limit)).all()]
            for job_id in ids:
                job = session.get(AutomationJob, job_id)
                job.status, job.attempts, job.run_after = "running", job.attempts + 1, now
        done = 0
        for job_id in ids:
            with self.db.session() as session:
                job = session.get(AutomationJob, job_id)
                handler = getattr(agent, f"job_{job.kind}")
                last = job.attempts >= job.max_attempts
                try:
                    with session.begin_nested():
                        job.result = handler(session, job.payload, run_id)
                    job.status, job.finished_at, job.error = "done", utcnow(), None
                    done += 1
                except LLMUnavailable as exc:
                    job.error = str(exc)
                    if last:
                        with session.begin_nested():
                            job.result = handler(session, job.payload, run_id, use_rules=True, reason=str(exc)[:80])
                        job.status, job.finished_at = "done", utcnow()
                        bus.log(session, agent_id, run_id, "retry", f"{job.kind}: model unavailable after {job.attempts} "
                                f"attempt(s); stored labelled rules fallback", level="warning")
                    else:
                        job.status, job.run_after = "queued", utcnow() + timedelta(seconds=min(600, 15 * 2 ** job.attempts))
                        bus.log(session, agent_id, run_id, "retry", f"{job.kind} attempt {job.attempts} failed ({exc}); "
                                "retry scheduled", level="warning")
                except Exception as exc:
                    job.error = f"{type(exc).__name__}: {exc}"
                    job.status = "dead" if last else "queued"
                    job.run_after = utcnow() + timedelta(seconds=min(600, 15 * 2 ** job.attempts))
                    bus.bump(session, agent_id, "failed_tasks")
                    bus.log(session, agent_id, run_id, "retry", f"{job.kind} failed: {job.error}", level="error")
                bus.wake_after_commit(session)
        return done

    # ------------------------------------------------------------------ workers
    def start_workers(self):
        from services.workers import WorkerSet
        if self.workers is None:
            self.workers = WorkerSet(self)
            self.workers.start()

    def stop_workers(self):
        if self.workers:
            self.workers.stop()
            self.workers = None
