"""AG-06 Maintenance and Machine Intelligence Agent - UAT (BRD AG-06 v1.0, section 12) plus KPI and business-rule checks.

UAT, exactly as in the BRD:
  UAT-MN-01  Simulated VMC stoppage burst -> ticket draft + Production event
  UAT-MN-02  No historian -> health report with gaps, not invented current
  UAT-MN-03  Repeat failure code -> recurring report
  UAT-MN-04  Duplicate alerts collapsed
  UAT-MN-05  Master "underperforming machines" uses this data

Also checked (BRD sections 7, 8 and 11):
  KPI        P1 notify < 1 min from event (P1 critical asset down)
  MN-BR-01   No sensor -> no fake vibration / current numbers
  7.1        Unknown is valid; do not coerce unknown to running
  MN-BR-06   OT network is read-only (KPI: 0 PLC write attempts succeed)
MN-BR-05 (no "available" while a blocking ticket is open) is tested in test_ag06_records.py (return to service
refused with 409) and test_hub.py (return-to-service with an open ticket).
"""
from datetime import timedelta

from fastapi.testclient import TestClient

from routes.quality import create_app
from routes.hub import install
from services.db import utcnow
from services.models import (
    AgentEvent, AuditLog, BreakdownHistory, MachineAbnormality, MachineStatus, MaintenanceTicket, Notification, SensorReading,
)
from services.workers import execute

from test_hub import API, HubCase, auth

DRAFT = ("Draft", "Pending Review")          # a ticket draft waits for the Maintenance Supervisor


class AG06Uat(HubCase):
    def setUp(self):
        super().setUp()
        self.client = self.enterContext(TestClient(install(
            create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
            hub_factory=lambda s, q: self.hub)))
        self.hub.simulator.tick()

    def abnormalities(self, machine_id, kind):
        with self.hub.db.session(readonly=True) as session:
            rows = session.query(MachineAbnormality).filter_by(machine_id=machine_id, abnormality_type=kind).all()
            return [type("Row", (), {"id": r.id, "priority": r.priority, "summary": r.summary, "evidence": r.evidence})
                    for r in rows]

    def health(self, machine_id):
        report = self.client.get(f"{API}/maintenance/reports/health").json()
        return next(m for m in report["machines"] if m["machine_id"] == machine_id)

    # ------------------------------------------------------------------------------------------------ BRD UAT
    def test_uat_mn_01_simulated_vmc_stoppage_burst_gives_ticket_draft_and_production_event(self):
        self.hub.simulator.trigger("repeated_stoppages")                  # 4 stops on VMC-02 within 90 minutes
        self.cycles(1)
        [abnormality] = self.abnormalities("VMC-02", "REPEATED_STOPPAGES")
        with self.hub.db.session(readonly=True) as session:
            tickets = session.query(MaintenanceTicket).filter_by(machine_id="VMC-02").all()
            self.assertTrue(tickets, "ticket draft created")
            self.assertTrue(all(t.status in DRAFT for t in tickets), "draft only - a supervisor approves")
            events = session.query(AgentEvent).filter_by(event_type="machine.abnormal", machine_id="VMC-02").all()
            self.assertEqual(len(events), 1, "one machine.abnormal event for Production")
            production = session.query(Notification).filter_by(recipient="Production", ref_id=str(abnormality.id)).count()
            self.assertEqual(production, 1, "Production is told about the abnormal machine")
        contract = next(c for c in self.client.get(f"{API}/integrations").json()["contracts"] if c["department"] == "Production")
        self.assertIn("machine.abnormal", contract["events"])               # the event is part of the Production contract

    def test_uat_mn_02_no_historian_gives_health_report_with_gaps_not_invented_current(self):
        self.hub.simulator.trigger("missing_sensor_data")                 # VMC-04 stops sending heartbeat and readings
        self.cycles(1)
        silent = self.health("VMC-04")
        self.assertEqual(silent["state"], "UNKNOWN")
        self.assertIn("No current heartbeat - live values withheld", silent["data_gaps"])
        self.assertTrue(all(v is None or v["stale"] for v in silent["sensor_values"].values()), "no current value shown")
        self.assertIsNotNone(silent["data_completeness_pct"])
        no_sensors = self.health("DIE-02")                                # die-casting cell with no sensors installed
        self.assertEqual(no_sensors["sensor_values"], {})
        self.assertTrue(any(g.startswith("Not installed:") and "current" in g for g in no_sensors["data_gaps"]))
        self.assertEqual(self.count(SensorReading, SensorReading.machine_id == "DIE-02"), 0, "no invented current")
        live = next(m for m in self.client.get(f"{API}/maintenance/live").json()["machines"] if m["id"] == "VMC-04")
        self.assertFalse(live["live"])                                    # no live feed for a machine without data

    def test_uat_mn_03_repeat_failure_code_gives_recurring_report(self):
        now = utcnow()
        with self.hub.db.session() as session:
            for n, days in enumerate((20, 6)):
                start = now - timedelta(days=days)
                session.add(BreakdownHistory(record_key=f"UAT-MN-03-{n}", machine_id="VMC-01", failure_code="BRG-WEAR-UAT",
                                             description="Spindle bearing wear, noise and heat", started_at=start,
                                             ended_at=start + timedelta(minutes=95)))
        execute(self.hub, "AG-06", "test")
        [abnormality] = self.abnormalities("VMC-01", "RECURRING_FAILURE")
        self.assertEqual(abnormality.evidence["failure_code"], "BRG-WEAR-UAT")
        self.assertEqual(abnormality.evidence["count"], 2)
        report = self.client.get(f"{API}/maintenance/recurring").json()
        row = next(r for r in report if r["machine_id"] == "VMC-01" and r["failure_code"] == "BRG-WEAR-UAT")
        self.assertEqual(row["breakdowns"], 2)
        self.assertTrue(row["recurring"])
        self.assertEqual(len(row["records"]), 2)                          # the evidence: both breakdown records

    def test_uat_mn_04_duplicate_alerts_collapsed(self):
        self.hub.simulator.trigger("repeated_stoppages")
        self.cycles(1)
        [first] = self.abnormalities("VMC-02", "REPEATED_STOPPAGES")
        with self.hub.db.session(readonly=True) as session:
            tickets_before = session.query(MaintenanceTicket).filter_by(machine_id="VMC-02").count()
            alerts_before = session.query(Notification).filter_by(ref_id=str(first.id)).count()
        self.hub.simulator.trigger("repeated_stoppages")                  # the same problem again in the same window
        self.cycles(2)
        self.assertEqual([a.id for a in self.abnormalities("VMC-02", "REPEATED_STOPPAGES")], [first.id])
        self.hub.simulator.trigger("abnormal_cycle_time")
        self.cycles(1)
        self.hub.simulator.trigger("abnormal_cycle_time")
        self.cycles(2)
        self.assertEqual(len(self.abnormalities("CNC-12", "CYCLE_TIME_VARIATION")), 1)
        with self.hub.db.session(readonly=True) as session:
            self.assertEqual(session.query(MaintenanceTicket).filter_by(machine_id="VMC-02").count(), tickets_before)
            self.assertEqual(session.query(Notification).filter_by(ref_id=str(first.id)).count(), alerts_before)

    def test_uat_mn_05_master_underperforming_machines_uses_this_data(self):
        self.hub.simulator.trigger("combined_incident")
        self.cycles()
        under = self.client.get(f"{API}/master/underperforming").json()
        self.assertIn("VMC-03", [m["machine_id"] for m in under["machines"]])
        self.assertTrue(all(m["reasons"] for m in under["machines"]))

    # ------------------------------------------------------------------------------------------------ KPI and rules
    def test_kpi_p1_critical_asset_down_notified_within_one_minute(self):
        observed = utcnow()
        response = self.client.post(f"{API}/ingest/machine-status", headers=auth("admin"), json=[
            {"machine_id": "DIE-04", "state": "DOWN", "observed_at": observed.isoformat() + "Z"}])
        self.assertEqual(response.status_code, 202)
        execute(self.hub, "AG-06", "wake")                                # a DOWN ingest wakes AG-06 immediately
        [abnormality] = self.abnormalities("DIE-04", "UNEXPECTED_DOWNTIME")
        self.assertEqual(abnormality.priority, "P1")                      # MN-BR-03: critical / sole-constraint machine
        with self.hub.db.session(readonly=True) as session:
            alerts = session.query(Notification).filter_by(priority="P1", ref_id=str(abnormality.id)).all()
            self.assertTrue({"Maintenance", "Production", "Master"} <= {n.recipient for n in alerts})
            latency = max((n.created_at - observed).total_seconds() for n in alerts)
            self.assertLessEqual(latency, 60, "KPI: P1 notify < 1 min from event")
            ticket = session.query(MaintenanceTicket).filter_by(machine_id="DIE-04").one()
            self.assertIn(ticket.status, DRAFT)
            self.assertEqual(session.query(AgentEvent).filter_by(event_type="machine.down", machine_id="DIE-04").count(), 1)
        impact = self.client.get(f"{API}/integrations/production/impact/DIE-04").json()
        self.assertFalse(impact["availability"]["available"])

    def test_mn_br_01_threshold_on_installed_sensor_only_and_no_fake_numbers(self):
        self.hub.simulator.trigger("sensor_threshold_violation")
        self.cycles(1)
        [row] = self.abnormalities("VMC-02", "SENSOR_THRESHOLD")
        self.assertIn("Vibration", row.summary)
        self.assertEqual(self.count(SensorReading, SensorReading.machine_id == "DIE-02"), 0)   # no sensors installed

    def test_unknown_is_valid_and_never_coerced_to_running(self):
        with self.hub.db.session() as session:
            status = session.get(MachineStatus, "VMC-04")
            status.reported_state, status.last_heartbeat = "RUN", utcnow() - timedelta(hours=2)
        execute(self.hub, "AG-06", "test")
        with self.hub.db.session(readonly=True) as session:
            self.assertEqual(session.get(MachineStatus, "VMC-04").state, "UNKNOWN")
        self.assertEqual(len(self.abnormalities("VMC-04", "HEARTBEAT_MISSING")), 1)
        risk = next(r for r in self.client.get(f"{API}/maintenance/risk").json() if r["machine_id"] == "VMC-04")
        self.assertIn("completeness_pct", risk)

    def test_mn_br_06_no_machine_start_stop_or_plc_write(self):
        for path in ("maintenance/machines/VMC-03/start", "maintenance/machines/VMC-03/stop",
                     "maintenance/machines/VMC-03/plc-write"):
            self.assertEqual(self.client.post(f"{API}/{path}", headers=auth("admin")).status_code, 403, path)
        with self.hub.db.session(readonly=True) as session:
            self.assertEqual(session.query(AuditLog).filter(AuditLog.allowed.is_(False)).count(), 3)   # refusals audited
