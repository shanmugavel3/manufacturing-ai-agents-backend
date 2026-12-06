"""Manufacturing AI Hub tests: agent independence, communication, dedupe, UNKNOWN states, dispatch holds,
retries, restart idempotency, RBAC, read-only OT and demo/live isolation."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from sqlalchemy import func, select

from services.quality.adapters import DemoGateway
from services.quality.analysis import Thresholds
from routes.quality import create_app
from services.quality.demo import demo_snapshot
from services.quality.service import QualityService
from services import bus
from routes.hub import install
from config import load_settings
from services.db import utcnow
from services.llm import LLMUnavailable
from services.models import (
    AgentEvent, AuditLog, AutomationJob, CapaRecord, CorrelatedIncident, Machine, MachineEvent, MachineStatus,
    MaintenanceTicket, QualityInvestigation, RejectionSpike, SensorReading,
)
from services.ot import OT
from services.runtime import Hub
from services.security import demo_token
from services.workers import acquire_lease, execute

API = "/api/hub"


def auth(user):
    return {"Authorization": f"Bearer {demo_token(user)}"}


# Set HUB_TEST_DATABASE_URL to a throwaway PostgreSQL database to run these tests on PostgreSQL instead of SQLite.
# Every test empties it first (public and quality schemas): never point it at a database whose data you need.
TEST_POSTGRES = os.getenv("HUB_TEST_DATABASE_URL", "").strip()


def empty_test_postgres():
    import psycopg2
    connection = psycopg2.connect(TEST_POSTGRES)
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute("DROP SCHEMA IF EXISTS quality CASCADE; DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    connection.close()
    return TEST_POSTGRES


class HubCase(unittest.TestCase):
    def setUp(self):
        self.folder = self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True))
        postgres = empty_test_postgres() if TEST_POSTGRES else None
        self.quality_service = QualityService(postgres or Path(self.folder) / "ag07.sqlite3",
                                              DemoGateway(demo_snapshot(datetime.now(timezone.utc), manufacturing=True)),
                                              Thresholds(), demo=True)
        self.addCleanup(self.quality_service.store.close)
        self.quality_service.sync(self.quality_service.gateway.snapshot())
        self.settings = load_settings(database_url=postgres or f"sqlite:///{Path(self.folder).as_posix()}/hub.sqlite3",
                                      llm_provider="rules", mode="demo", admin_token="")
        self.hub = self.make_hub()

    def make_hub(self):
        hub = Hub(self.settings, self.quality_service, simulator_seed=7)
        self.addCleanup(hub.db.dispose)
        return hub

    def cycles(self, rounds=3, hub=None):
        hub = hub or self.hub
        for _ in range(rounds):
            hub.simulator._advance_pending()
            execute(hub, "AG-06", "test")
            execute(hub, "AG-07", "test")
            hub.simulator._advance_pending()
            execute(hub, "AG-07", "test")
            execute(hub, "AG-06", "test")

    def combined(self):
        self.hub.simulator.tick()
        self.hub.simulator.trigger("combined_incident")
        self.cycles()

    def count(self, model, *where):
        with self.hub.db.session() as session:
            return session.scalar(select(func.count()).select_from(model).where(*where))


class AgentBehaviourTests(HubCase):
    def test_agents_communicate_and_correlate_combined_incident(self):
        self.combined()
        with self.hub.db.session() as session:
            spike = session.scalars(select(RejectionSpike).where(RejectionSpike.batch_id == "CAST-105",
                                                                 RejectionSpike.product_id == "PH-300")).one()
            self.assertAlmostEqual(spike.rejection_rate, 12.0)
            # baseline = PH-300 IPQC history of the previous 28 days (normal rate ~1.9 %, varying day to day)
            self.assertGreater(spike.baseline_rate, 1.0)
            self.assertLess(spike.baseline_rate, 3.0)
            self.assertGreaterEqual(spike.rejection_rate, 2 * spike.baseline_rate)
            types = {e.event_type for e in session.scalars(select(AgentEvent).where(
                AgentEvent.correlation_id == spike.correlation_id)).all()}
            self.assertTrue({"quality.spike.detected", "quality.correlation.requested",
                             "maintenance.correlation.completed"} <= types)
            ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.machine_id == "VMC-03")).one()
            self.assertEqual(ticket.priority, "P1")
            self.assertIn(ticket.status, ("Draft", "Pending Review"))
            incident = session.scalars(select(CorrelatedIncident)).one()
            self.assertEqual((incident.machine_id, incident.batch_id), ("VMC-03", "CAST-105"))
            self.assertEqual(incident.review_status, "Pending Human Review")
            text = " ".join([incident.possible_relationship or "", *(incident.caveats or [])]).lower()
            self.assertIn("not", text)                       # correlation is not causation
            self.assertIn("casting", text)                   # porosity/blowhole originate upstream
            self.assertNotIn("caused the casting", text)
            capa = session.scalars(select(CapaRecord).where(CapaRecord.spike_id == spike.id)).one()
            self.assertEqual(capa.status, "Pending Human Review")
            self.assertTrue(all(h["status"] == "hypothesis" for h in capa.potential_root_causes))
        self.assertEqual(self.count(AgentEvent, AgentEvent.status.in_(["failed", "dead"])), 0)

    def test_agent_failure_is_isolated(self):
        with patch.object(self.hub.maintenance, "run_cycle", side_effect=RuntimeError("MES timeout")):
            failed = execute(self.hub, "AG-06", "test")
        ok = execute(self.hub, "AG-07", "test")
        self.assertEqual(failed["status"], "Error")
        self.assertEqual(ok["status"], "Completed")
        with self.hub.db.session() as session:
            from services.models import Agent
            self.assertEqual(session.get(Agent, "AG-06").status, "Error")
            self.assertEqual(session.get(Agent, "AG-07").status, "Running")
        self.assertEqual(execute(self.hub, "AG-06", "retry")["status"], "Completed")

    def test_event_dedupe_and_hop_limit(self):
        with self.hub.db.session() as session:
            first = bus.publish(session, "machine.abnormal", "AG-06", target="AG-07", dedupe_key="dup-1", correlation_id="c1")
            second = bus.publish(session, "machine.abnormal", "AG-06", target="AG-07", dedupe_key="dup-1", correlation_id="c1")
            looped = bus.publish(session, "maintenance.correlation.completed", "AG-06", target="AG-07",
                                 dedupe_key="loop-1", correlation_id="c2", hop=bus.MAX_HOPS + 1)
            self.assertIsNotNone(first)
            self.assertIsNone(second)
            self.assertEqual(looped.status, "skipped")
            with self.assertRaises(ValueError):
                bus.publish(session, "plc.write", "AG-06", dedupe_key="x", correlation_id="c3")
        self.assertEqual(self.count(AgentEvent, AgentEvent.dedupe_key == "dup-1"), 1)

    def test_repeated_cycles_do_not_duplicate_records(self):
        self.combined()
        before = [self.count(m) for m in (RejectionSpike, CapaRecord, MaintenanceTicket, CorrelatedIncident)]
        self.cycles(2)
        self.assertEqual(before, [self.count(m) for m in (RejectionSpike, CapaRecord, MaintenanceTicket, CorrelatedIncident)])

    def test_restart_is_idempotent(self):
        self.combined()
        before = [self.count(m) for m in (RejectionSpike, CapaRecord, MaintenanceTicket, CorrelatedIncident, AgentEvent)]
        restarted = self.make_hub()                       # same database, fresh process state
        self.cycles(2, hub=restarted)
        after = [self.count(m) for m in (RejectionSpike, CapaRecord, MaintenanceTicket, CorrelatedIncident)]
        self.assertEqual(before[:4], after)

    def test_stale_heartbeat_becomes_unknown_not_run(self):
        self.hub.simulator.tick()
        with self.hub.db.session() as session:
            status = session.get(MachineStatus, "LT-01")
            status.reported_state, status.last_heartbeat = "RUN", utcnow() - timedelta(hours=2)
        execute(self.hub, "AG-06", "test")
        with self.hub.db.session() as session:
            self.assertEqual(session.get(MachineStatus, "LT-01").state, "UNKNOWN")
        with TestClient(install(create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
                                hub_factory=lambda s, q: self.hub)) as client:
            machine = next(m for m in client.get(f"{API}/maintenance/machines").json() if m["id"] == "LT-01")
            self.assertEqual(machine["state"], "UNKNOWN")
            self.assertIsNone(machine["cycle_time_s"])
            self.assertIsNone(machine["utilization_pct"])

    def test_no_sensor_values_fabricated_for_uninstrumented_machine(self):
        self.hub.simulator.tick()
        self.hub.simulator.trigger("missing_sensor_data")
        self.cycles(1)
        with self.hub.db.session() as session:
            self.assertEqual(session.get(Machine, "DIE-02").sensors, [])
        self.assertEqual(self.count(SensorReading, SensorReading.machine_id == "DIE-02"), 0)

    def test_repeated_stoppages_trigger_ticket(self):
        self.hub.simulator.tick()
        self.hub.simulator.trigger("repeated_stoppages")
        self.cycles(1)
        stops = self.count(MachineEvent, MachineEvent.event_type == "STOP")
        self.assertGreaterEqual(stops, 3)
        self.assertGreaterEqual(self.count(MaintenanceTicket), 1)

    def test_failed_event_is_retried_then_dead_lettered(self):
        with self.hub.db.session() as session:
            bus.publish(session, "quality.correlation.requested", "AG-07", target="AG-06", dedupe_key="retry-1",
                        correlation_id="r1", payload={"machines": ["VMC-03"]})
        with patch.object(self.hub.maintenance, "answer_correlation", side_effect=RuntimeError("boom")):
            for _ in range(bus.MAX_EVENT_ATTEMPTS):
                self.hub.maintenance.process_events("t")
                with self.hub.db.session() as session:
                    event = session.scalars(select(AgentEvent).where(AgentEvent.dedupe_key == "retry-1")).one()
                    event.next_attempt_at = utcnow() - timedelta(seconds=1)
        with self.hub.db.session() as session:
            event = session.scalars(select(AgentEvent).where(AgentEvent.dedupe_key == "retry-1")).one()
            self.assertEqual((event.status, event.attempts), ("dead", bus.MAX_EVENT_ATTEMPTS))

    def test_llm_failure_retries_then_labels_rules_fallback(self):
        class Down:
            name = "Claude (down)"

            def complete(self, *args, **kwargs):
                raise LLMUnavailable("overloaded")

        self.hub.llm = Down()
        self.combined()
        for _ in range(6):
            with self.hub.db.session() as session:
                for job in session.scalars(select(AutomationJob).where(AutomationJob.status == "queued")).all():
                    job.run_after = utcnow() - timedelta(seconds=1)
            self.hub.run_jobs("AG-07", "t")
            self.hub.run_jobs("AG-06", "t")
        with self.hub.db.session() as session:
            jobs = session.scalars(select(AutomationJob).where(AutomationJob.kind == "quality_investigation")).all()
            self.assertTrue(jobs)
            self.assertTrue(all(j.status == "done" for j in jobs))
            engines = {i.engine for i in session.scalars(select(QualityInvestigation)).all()}
            self.assertTrue(any(e and e.startswith("Rules fallback") for e in engines))

    def test_worker_lease_prevents_double_execution(self):
        with self.hub.db.session() as session:
            self.assertTrue(acquire_lease(session, "AG-06", "worker-a"))
        with self.hub.db.session() as session:
            self.assertFalse(acquire_lease(session, "AG-06", "worker-b"))
            self.assertTrue(acquire_lease(session, "AG-06", "worker-a"))


class ApiSecurityTests(HubCase):
    def setUp(self):
        super().setUp()
        self.client = self.enterContext(TestClient(install(
            create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
            hub_factory=lambda s, q: self.hub)))

    def test_forbidden_actions_are_refused_audited_and_never_reach_ot(self):
        start = OT.write_attempts
        for path in ("maintenance/machines/VMC-03/start", "maintenance/machines/VMC-03/stop",
                     "maintenance/machines/VMC-03/plc-write", "quality/holds/CAST-105/release"):
            self.assertEqual(self.client.post(f"{API}/{path}", headers=auth("admin")).status_code, 403, path)
        self.assertEqual(OT.write_attempts, start)
        self.assertGreaterEqual(self.count(AuditLog, AuditLog.allowed.is_(False)), 4)

    def test_role_permissions_are_enforced(self):
        self.combined()
        capa = self.client.get(f"{API}/quality/capa").json()[0]["capa_id"]
        ticket = self.client.get(f"{API}/maintenance/tickets").json()[0]["ticket_no"]
        self.assertEqual(self.client.post(f"{API}/quality/capa/{capa}/review", json={"decision": "approve"},
                                          headers=auth("q.engineer")).status_code, 403)
        self.assertEqual(self.client.post(f"{API}/maintenance/tickets/{ticket}/review", json={"decision": "approve"},
                                          headers=auth("m.engineer")).status_code, 403)
        self.assertEqual(self.client.post(f"{API}/simulator/start").status_code, 403)            # anonymous viewer
        self.assertEqual(self.client.get(f"{API}/audit").status_code, 403)
        self.assertEqual(self.client.get(f"{API}/me", headers={"Authorization": "Bearer wrong"}).status_code, 401)
        self.assertEqual(self.client.post(f"{API}/quality/capa/{capa}/review", json={"decision": "approve"},
                                          headers=auth("q.manager")).status_code, 200)
        sales = self.client.get(f"{API}/quality/complaints", headers=auth("sales")).json()
        self.assertTrue(all("message" not in row and "body" not in row for row in sales))

    def test_open_ticket_blocks_return_to_service_and_hold_blocks_dispatch(self):
        self.combined()
        response = self.client.post(f"{API}/maintenance/machines/VMC-03/return-to-service", headers=auth("m.supervisor"))
        self.assertEqual(response.status_code, 409)
        self.assertEqual(self.client.get(f"{API}/quality/clearance", params={"batch": "CAST-105"}).json()["status"], "NOT CLEARED")
        self.assertEqual(self.client.get(f"{API}/quality/clearance", params={"batch": "NO-SUCH-BATCH"}).json()["status"], "UNKNOWN")

    def test_ticket_closure_is_human_and_notifies_quality_agent(self):
        self.combined()
        ticket = next(t for t in self.client.get(f"{API}/maintenance/tickets").json() if t["machine_id"] == "VMC-03")
        self.assertIn(ticket["status"], ("Draft", "Pending Review"))      # never auto-approved or auto-closed
        no = ticket["ticket_no"]
        self.assertEqual(self.client.post(f"{API}/maintenance/tickets/{no}/close", json={"note": "x"},
                                          headers=auth("m.supervisor")).status_code, 409)   # drafts cannot close
        self.client.post(f"{API}/maintenance/tickets/{no}/review", json={"decision": "approve"}, headers=auth("m.supervisor"))
        self.assertEqual(self.client.post(f"{API}/maintenance/tickets/{no}/close", json={"note": "bearing replaced"},
                                          headers=auth("m.supervisor")).status_code, 200)
        self.assertEqual(self.count(AgentEvent, AgentEvent.event_type == "maintenance.ticket.closed",
                                    AgentEvent.target_agent == "AG-07"), 1)

    def test_ingest_rejects_uninstalled_sensors_and_unknown_machines(self):
        now = datetime.now(timezone.utc).isoformat()
        bad = self.client.post(f"{API}/ingest/sensor-readings", headers=auth("admin"), json=[
            {"machine_id": "DIE-02", "tag": "temperature", "value": 200, "unit": "C", "observed_at": now}])
        self.assertEqual(bad.status_code, 422)
        unknown = self.client.post(f"{API}/ingest/machine-status", headers=auth("admin"), json=[
            {"machine_id": "GHOST-1", "state": "RUN", "observed_at": now}])
        self.assertEqual(unknown.status_code, 422)
        self.assertEqual(self.client.post(f"{API}/ingest/machine-status", json=[]).status_code, 403)

    def test_dashboard_and_pages_render(self):
        self.combined()
        for path in ("overview", "agents", "incidents", "quality/spikes", "maintenance/overview", "maintenance/machines",
                     "maintenance/risk", "maintenance/downtime", "maintenance/recurring", "maintenance/impact",
                     "maintenance/reports/health", "reports/daily", "data-sources", "automation/jobs", "settings",
                     "simulator", "security/summary"):
            self.assertEqual(self.client.get(f"{API}/{path}").status_code, 200, path)


class ModeIsolationTests(unittest.TestCase):
    def test_live_mode_requires_admin_token_and_disables_simulator(self):
        with TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            url = f"sqlite:///{Path(folder).as_posix()}/live.sqlite3"
            with self.assertRaises(ValueError):
                load_settings(database_url=url, mode="live", admin_token="")
            hub = Hub(load_settings(database_url=url, mode="live", admin_token="x" * 32, llm_provider="rules"))
            try:
                with self.assertRaises(PermissionError):
                    hub.simulator.trigger("combined_incident")
                with self.assertRaises(PermissionError):
                    hub.simulator.control("start")
                with hub.db.session() as session:
                    self.assertEqual(session.scalar(select(func.count()).select_from(Machine)), 0)   # no demo plant in live
            finally:
                hub.db.dispose()

    def test_default_databases_are_separate_per_mode(self):
        with patch.dict("os.environ", {"HUB_DATABASE_URL": ""}):
            demo = load_settings(mode="demo").database_url
        self.assertIn("hub-demo", demo)
        self.assertNotIn("hub-live", demo)


if __name__ == "__main__":
    unittest.main()
