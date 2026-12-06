"""Manual entry (machine master, machine log, abnormality reports) and realistic demo data.

Everything entered by hand is stored in the hub database, audited, labelled with who entered it and handled by
AG-06 exactly like data from MES / IoT. Demo data comes from the simulator, which writes to the same database.
"""
from datetime import timedelta

from fastapi.testclient import TestClient
from sqlalchemy import select

from routes.quality import create_app
from routes.hub import install
from services.db import utcnow
from services.models import (
    AuditLog, BreakdownHistory, DowntimeRecord, Inspection, Machine, MachineAbnormality, MachineStatus, MaintenanceTicket,
    Notification, RejectionSpike, SensorReading,
)
from services.workers import execute

from test_hub import API, HubCase, auth

NEW_MACHINE = {"id": "GRD-05", "name": "Surface Grinder 5", "machine_type": "Other", "process": "machining",
               "plant": "Plant 1", "line": "Shafts", "planned_hours_per_day": 16, "standard_cycle_s": 90, "sensors": ["vibration", "current"],
               "thresholds": {"vibration": {"max": 6.5}, "current": {"max": 25}}, "pm_interval_hours": 500,
               "data_source": "manual", "notes": "Old grinder, no MES connection"}


class ManualCase(HubCase):
    def setUp(self):
        super().setUp()
        self.client = self.enterContext(TestClient(install(
            create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
            hub_factory=lambda s, q: self.hub)))

    def add_machine(self, user="admin", **changes):
        return self.client.post(f"{API}/machines", json={**NEW_MACHINE, **changes}, headers=auth(user))

    def log(self, body, user="m.engineer"):
        return self.client.post(f"{API}/manual/machine-log", json=body, headers=auth(user))

    def status(self, machine_id):
        with self.hub.db.session() as session:
            row = session.get(MachineStatus, machine_id)
            return row.state, row.source, row.last_heartbeat


class MachineMasterTests(ManualCase):
    def test_add_machine_is_stored_audited_and_unknown_until_first_entry(self):
        response = self.add_machine()
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["state"], "UNKNOWN")
        machines = {m["id"]: m for m in self.client.get(f"{API}/maintenance/machines").json()}
        self.assertIn("GRD-05", machines)
        self.assertEqual(machines["GRD-05"]["data_source"], "Manual")
        self.assertFalse(machines["GRD-05"]["is_simulated"])
        self.assertEqual(machines["GRD-05"]["sensors_not_installed"], ["pressure", "temperature"])
        self.assertEqual(self.count(AuditLog, AuditLog.action == "machine.create", AuditLog.target == "GRD-05"), 1)
        self.assertEqual(self.add_machine().status_code, 409)

    def test_validation_and_permissions(self):
        self.assertEqual(self.add_machine(id="grd 5").status_code, 422)                       # id format
        self.assertEqual(self.add_machine(thresholds={"pressure": {"max": 9}}).status_code, 422)   # sensor not installed
        self.assertEqual(self.add_machine(thresholds={"current": {"min": 30, "max": 10}}).status_code, 422)
        self.assertEqual(self.add_machine(user="m.engineer").status_code, 403)                # no machine.manage
        self.assertEqual(self.add_machine(user="m.supervisor").status_code, 201)

    def test_edit_machine_records_what_changed(self):
        self.add_machine()
        body = {k: v for k, v in NEW_MACHINE.items() if k != "id"}
        response = self.client.put(f"{API}/machines/GRD-05", json={**body, "name": "Surface Grinder 5 (rebuilt)", "critical": True},
                                   headers=auth("m.supervisor"))
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["changed"], ["critical", "name"])
        with self.hub.db.session() as session:
            self.assertTrue(session.get(Machine, "GRD-05").critical)
            row = session.scalars(select(AuditLog).where(AuditLog.action == "machine.update")).one()
            self.assertEqual(row.details["changes"]["name"]["old"], "Surface Grinder 5")
        self.assertEqual(self.client.put(f"{API}/machines/NOPE-1", json=body, headers=auth("admin")).status_code, 404)


class MachineLogTests(ManualCase):
    def test_manual_state_and_readings_are_stored_and_used_by_ag06(self):
        self.add_machine()
        response = self.log({"machine_id": "GRD-05", "state": "RUN", "utilization_pct": 71, "cycle_time_s": 94,
                             "operating_hours": 1200, "readings": {"vibration": 2.4, "current": 14.2}})
        self.assertEqual(response.status_code, 201, response.text)
        execute(self.hub, "AG-06", "test")
        state, source, _ = self.status("GRD-05")
        self.assertEqual(state, "RUN")
        self.assertTrue(source.startswith("Manual - "))
        with self.hub.db.session() as session:
            readings = session.scalars(select(SensorReading).where(SensorReading.machine_id == "GRD-05")).all()
            self.assertEqual({r.tag for r in readings}, {"vibration", "current"})
            self.assertTrue(all(r.source.startswith("Manual - ") and not r.is_simulated for r in readings))
        self.assertEqual(self.count(AuditLog, AuditLog.action == "manual.machine_log"), 1)

    def test_manual_state_is_valid_for_one_shift_then_unknown(self):
        self.add_machine()
        self.log({"machine_id": "GRD-05", "state": "RUN"})
        with self.hub.db.session() as session:          # an hour later: still trusted (automatic machines: 3 minutes)
            session.get(MachineStatus, "GRD-05").last_heartbeat = utcnow() - timedelta(hours=1)
        execute(self.hub, "AG-06", "test")
        self.assertEqual(self.status("GRD-05")[0], "RUN")
        with self.hub.db.session() as session:          # nine hours later: no fresh entry, so UNKNOWN (never assumed)
            session.get(MachineStatus, "GRD-05").last_heartbeat = utcnow() - timedelta(hours=9)
        execute(self.hub, "AG-06", "test")
        self.assertEqual(self.status("GRD-05")[0], "UNKNOWN")

    def test_rules_refuse_impossible_entries(self):
        self.add_machine()
        future = (utcnow() + timedelta(hours=2)).isoformat() + "Z"
        cases = [
            {"machine_id": "GRD-05", "readings": {"pressure": 5}},                # sensor not installed: no value stored
            {"machine_id": "VMC-01", "state": "DOWN"},                            # state of an MES machine comes from MES
            {"machine_id": "GRD-05", "state": "RUN", "observed_at": future},     # future time
            {"machine_id": "GRD-05"},                                             # nothing entered
            {"machine_id": "GRD-05", "stop": {"reason": "Breakdown"}},           # stop without duration and not ongoing
        ]
        for body in cases:
            status = self.log(body).status_code
            self.assertIn(status, (404, 422), body)
        self.assertEqual(self.log({"machine_id": "NOPE-9", "state": "RUN"}).status_code, 404)
        self.log({"machine_id": "GRD-05", "operating_hours": 100})
        self.assertEqual(self.log({"machine_id": "GRD-05", "operating_hours": 90}).status_code, 422)  # counter going back
        self.assertEqual(self.log({"machine_id": "GRD-05", "state": "RUN"}, user="q.engineer").status_code, 403)
        # stops, cycles and readings may be entered for MES machines too
        self.assertEqual(self.log({"machine_id": "VMC-01", "stop": {"reason": "Tool change", "minutes": 6}}).status_code, 201)

    def test_manual_stops_feed_repeated_stoppage_rule_and_down_feeds_unexpected_downtime(self):
        self.add_machine()
        now = utcnow()
        for minutes in (70, 40, 10):
            response = self.log({"machine_id": "GRD-05", "stop": {"reason": "Minor stop", "minutes": 3, "failure_code": "WHEEL-LOAD",
                                                                  "started_at": (now - timedelta(minutes=minutes)).isoformat() + "Z"}})
            self.assertEqual(response.status_code, 201, response.text)
        self.log({"machine_id": "GRD-05", "stop": {"reason": "Changeover", "minutes": 20}})     # planned: not a stoppage
        self.log({"machine_id": "GRD-05", "state": "DOWN"})
        execute(self.hub, "AG-06", "test")
        with self.hub.db.session() as session:
            kinds = {a.abnormality_type for a in session.scalars(select(MachineAbnormality).where(
                MachineAbnormality.machine_id == "GRD-05")).all()}
            self.assertIn("REPEATED_STOPPAGES", kinds)
            self.assertIn("UNEXPECTED_DOWNTIME", kinds)
            planned = session.scalars(select(DowntimeRecord).where(DowntimeRecord.machine_id == "GRD-05",
                                                                   DowntimeRecord.reason == "Changeover")).one()
            self.assertTrue(planned.planned)
        self.log({"machine_id": "GRD-05", "state": "RUN"})          # running again: open downtime is closed
        self.assertEqual(self.count(DowntimeRecord, DowntimeRecord.machine_id == "GRD-05", DowntimeRecord.ended_at.is_(None)), 0)


class AbnormalityReportTests(ManualCase):
    def report(self, user="m.engineer", **body):
        data = {"machine_id": "DIE-01", "abnormality_type": "SMOKE_OR_BURNING_SMELL", "severity": "critical",
                "description": "Smoke from the hydraulic power pack near the shot end", **body}
        return self.client.post(f"{API}/manual/abnormalities", json=data, headers=auth(user))

    def test_report_creates_p1_abnormality_ticket_draft_and_notifications(self):
        response = self.report()
        self.assertEqual(response.status_code, 201, response.text)
        result = response.json()
        self.assertTrue(result["created"])
        self.assertEqual(result["abnormality"]["priority"], "P1")                 # critical severity
        self.assertEqual(result["abnormality"]["source"], "Manual report")
        self.assertEqual(result["abnormality"]["reported_by"], "Karthik Selvan")
        self.assertFalse(result["abnormality"]["is_simulated"])
        self.assertTrue(result["ticket_no"])
        with self.hub.db.session() as session:
            ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.ticket_no == result["ticket_no"])).one()
            self.assertIn(ticket.status, ("Draft", "Pending Review"))            # supervisor still decides
            self.assertTrue(ticket.blocking)
            recipients = {n.recipient for n in session.scalars(select(Notification).where(
                Notification.ref_type == "abnormality", Notification.ref_id == str(result["abnormality"]["id"]))).all()}
            self.assertTrue({"Maintenance", "Production"} <= recipients)
        self.assertEqual(self.count(AuditLog, AuditLog.action == "manual.abnormality_report"), 1)

    def test_second_report_joins_open_abnormality_and_low_severity_is_not_blocking(self):
        first = self.report().json()
        second = self.report(description="Smell is still there after restart").json()
        self.assertFalse(second["created"])
        self.assertEqual(second["abnormality"]["id"], first["abnormality"]["id"])
        self.assertEqual(len(second["abnormality"]["evidence"]["further_reports"]), 1)
        low = self.report(machine_id="VMC-02", abnormality_type="ABNORMAL_NOISE", severity="low",
                          description="Light whine from the spindle at high rpm").json()
        self.assertEqual(low["abnormality"]["priority"], "P3")
        with self.hub.db.session() as session:
            ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.ticket_no == low["ticket_no"])).one()
            self.assertFalse(ticket.blocking)

    def test_report_validation_and_permissions(self):
        self.assertEqual(self.report(abnormality_type="ALIENS").status_code, 422)
        self.assertEqual(self.report(description="bad").status_code, 422)
        self.assertEqual(self.report(machine_id="NOPE-1").status_code, 404)
        self.assertEqual(self.report(user="sales").status_code, 403)
        self.assertEqual(self.report(user="production").status_code, 201)       # operators via Production may report
        entries = self.client.get(f"{API}/manual/entries").json()
        self.assertEqual(entries[0]["action"], "manual.abnormality_report")
        options = self.client.get(f"{API}/manual/options").json()
        self.assertIn("SMOKE_OR_BURNING_SMELL", {t["id"] for t in options["abnormality_types"]})


class RealisticDemoDataTests(ManualCase):
    def test_history_is_varied_and_never_looks_like_a_spike(self):
        self.hub.simulator.tick()                    # seeds 30 days of history into the database
        execute(self.hub, "AG-07", "test")
        with self.hub.db.session() as session:
            rows = session.scalars(select(DowntimeRecord).where(DowntimeRecord.record_key.like("SIM-H2-DT-%"))).all()
            self.assertGreaterEqual(len({r.started_at.date() for r in rows}), 28)
            self.assertTrue(any(r.planned for r in rows) and any(not r.planned for r in rows))
            self.assertGreaterEqual(len({r.reason for r in rows}), 5)
            self.assertGreaterEqual(session.query(BreakdownHistory).count(), 8)
            history_lots = session.scalars(select(Inspection).where(Inspection.inspected_at < utcnow() - timedelta(days=1))).all()
            self.assertTrue({"IQC", "IPQC"} <= {lot.stage for lot in history_lots})
            spikes = session.scalars(select(RejectionSpike)).all()
            self.assertFalse([s.batch_id for s in spikes if "-D" in s.batch_id or "GRN" in s.batch_id])
        stats = self.client.get(f"{API}/integrations/procurement/suppliers").json()["statistics"]["supplier_iqc"]
        by_name = {s["name"]: s for s in stats}
        self.assertGreaterEqual(len({"Sunrise Alloys", "Eastgate Metals", "Northfield Steel"} & set(by_name)), 3)
        self.assertGreater(by_name["Eastgate Metals"]["rejection_pct"], 4)          # the one supplier above the limit
        self.assertLess(by_name["Sunrise Alloys"]["rejection_pct"], 2)
        self.hub.simulator.tick()                    # history is added only once
        with self.hub.db.session() as session:
            self.assertEqual(session.scalars(select(DowntimeRecord).where(DowntimeRecord.record_key.like("SIM-H2-DT-%"))).all().__len__(), len(rows))

    def test_machines_behave_differently_and_manual_machines_are_never_simulated(self):
        self.add_machine()
        self.hub.simulator.tick()
        with self.hub.db.session() as session:
            utilisation = {s.machine_id: s.utilization_pct for s in session.scalars(select(MachineStatus)).all()
                           if s.machine_id != "GRD-05"}
            self.assertGreater(len(set(utilisation.values())), 6)
            self.assertTrue(all(55 <= u <= 100 for u in utilisation.values()))
            self.assertLess(utilisation["LT-01"], utilisation["VMC-03"])
            grinder = session.get(MachineStatus, "GRD-05")
            self.assertIsNone(grinder.last_heartbeat)
            self.assertEqual(session.query(SensorReading).filter(SensorReading.machine_id == "GRD-05").count(), 0)
