"""AG-06 BRD v1.0 manual data entry: every form is stored in the database, audited, published as an event and processed
by AG-06 (validation, thresholds, abnormalities, ticket drafts, notifications, PM recommendations). People decide."""
import base64
from datetime import timedelta

from sqlalchemy import select

from services.db import utcnow
from services.models import (
    AgentEvent, AuditLog, Attachment, Machine, BreakdownReport, MachineAbnormality, MachineReading, MachineStatus, MaintenanceActivity,
    MaintenanceTicket, Notification, PreventiveMaintenance, ReadingImport, SensorReading, ThresholdChange,
)
from services.workers import execute

from test_hub import API, auth
from test_manual_entry import ManualCase

FULL_MACHINE = {"id": "PRS-07", "name": "Hydraulic Press 7", "machine_type": "Press", "plant": "Plant 1", "line": "Forming",
                "location": "Bay 3", "manufacturer": "Acme Presses", "model_number": "HP-250", "installed_on": "2019-04-01",
                "standard_cycle_s": 30, "planned_hours_per_day": 16, "criticality": "Medium", "critical": False,
                "sole_constraint": False, "sensors": ["temperature", "current"],
                "thresholds": {"temperature": {"max": 70}, "current": {"max": 40}}, "data_source": "Manual",
                "pm_interval_hours": 320, "last_maintenance_at": "2026-10-01"}


def when(minutes=0):
    return (utcnow() - timedelta(minutes=minutes)).isoformat() + "Z"


class Ag06Case(ManualCase):
    def run_agent(self):
        result = execute(self.hub, "AG-06", "test")
        self.assertEqual(result["status"], "Completed", result)
        return result

    def post(self, path, body, user="m.engineer"):
        return self.client.post(f"{API}{path}", json=body, headers=auth(user))

    def reading(self, user="m.engineer", **body):
        data = {"machine_id": "VMC-01", "observed_at": when(), "operator": "R. Kumar",
                "measurement_source": "Machine HMI / counter", **body}
        return self.post("/manual/readings", data, user)

    def breakdown(self, user="m.engineer", **body):
        data = {"machine_id": "DIE-04", "occurred_at": when(5), "breakdown_type": "Hydraulic", "failure_code": "HYD-LEAK",
                "description": "Oil leaking from the shot cylinder seal, pressure dropping", "machine_condition": "Stopped",
                "symptoms": ["Leak", "Alarm on HMI"], "production_interrupted": True, "priority_recommendation": "P2",
                "reported_by": "S. Devi", **body}
        return self.post("/maintenance/breakdowns", data, user)


class MachineMasterAndThresholdTests(Ag06Case):
    def test_add_edit_deactivate_activate(self):
        response = self.post("/machines", FULL_MACHINE, "admin")
        self.assertEqual(response.status_code, 201, response.text)
        machine = response.json()
        self.assertEqual((machine["state"], machine["data_source"], machine["process"]), ("UNKNOWN", "Manual", "forming"))
        self.assertEqual(machine["manufacturer"], "Acme Presses")
        self.assertEqual(self.post("/machines", FULL_MACHINE, "admin").status_code, 409)               # duplicate ID
        missing = {k: v for k, v in FULL_MACHINE.items() if k != "plant"}
        self.assertEqual(self.post("/machines", {**missing, "id": "PRS-08"}, "admin").status_code, 422)  # mandatory field
        self.assertEqual(self.post("/machines", {**FULL_MACHINE, "id": "PRS-09"}, "m.engineer").status_code, 403)
        # deactivate: no data accepted, hidden from live monitoring, history kept
        self.assertEqual(self.post("/machines/PRS-07/deactivate", {"reason": "Moved to plant 2"}, "admin").status_code, 200)
        live = {m["id"] for m in self.client.get(f"{API}/maintenance/machines").json()}
        self.assertNotIn("PRS-07", live)
        self.assertEqual(self.reading(machine_id="PRS-07", temperature=40).status_code, 409)
        self.assertEqual(self.post("/machines/PRS-07/activate", {"reason": "Back in plant 1"}, "admin").status_code, 200)
        self.assertEqual(self.reading(machine_id="PRS-07", temperature=40).status_code, 201)
        with self.hub.db.session() as session:
            actions = set(session.scalars(select(AuditLog.action).where(AuditLog.target == "PRS-07")).all())
        self.assertTrue({"machine.create", "machine.deactivate", "machine.activate"} <= actions)

    def test_thresholds_only_for_configured_sensors_have_history_and_are_used_immediately(self):
        url = "/machines/VMC-01/thresholds"
        body = {"sensor_limits": {"vibration": {"max": 5}, "current": {"max": 30}}, "rules": {"max_stoppages": 2},
                "reason": "OEM bulletin: lower vibration limit"}
        self.assertEqual(self.client.put(f"{API}{url}", json=body, headers=auth("m.engineer")).status_code, 403)
        bad = {**body, "sensor_limits": {"temperature": {"max": 60}}}                       # VMC-01 has no temperature sensor
        self.assertEqual(self.client.put(f"{API}{url}", json=bad, headers=auth("m.supervisor")).status_code, 422)
        self.assertEqual(self.client.put(f"{API}{url}", json={**body, "rules": {"max_stoppages": 0}},
                                         headers=auth("m.supervisor")).status_code, 422)
        response = self.client.put(f"{API}{url}", json=body, headers=auth("m.supervisor"))
        self.assertEqual(response.status_code, 200, response.text)
        view = response.json()
        self.assertEqual(view["rules"]["max_stoppages"]["source"], "machine")
        self.assertEqual(view["history"][0]["changes"]["sensor.vibration"], {"old": {"max": 7.1}, "new": {"max": 5.0}})
        self.assertEqual(self.count(ThresholdChange, ThresholdChange.machine_id == "VMC-01"), 1)
        self.assertEqual(self.count(AuditLog, AuditLog.action == "threshold.update"), 1)
        # 6 mm/s was fine under the old 7.1 limit; with the new 5 mm/s limit AG-06 raises it at once
        reading = self.reading(vibration=6.0).json()["reading"]
        self.run_agent()
        detail = self.client.get(f"{API}/manual/readings/{reading['id']}").json()
        self.assertEqual(detail["result"]["outcome"], "Abnormal", detail["result"])


class ReadingTests(Ag06Case):
    def test_normal_reading_is_stored_labelled_and_raises_nothing(self):
        response = self.reading(vibration=2.1, current=12.5, cycle_time_s=56, operating_minutes=50, downtime_minutes=10,
                                state="RUN", observations="Running smoothly")
        self.assertEqual(response.status_code, 201, response.text)
        reading = response.json()["reading"]
        self.assertEqual((reading["data_source"], reading["status"], reading["utilisation_pct"]), ("Manual", "Received", 83.3))
        self.assertEqual(reading["shift"] in ("A", "B", "C"), True)
        self.assertEqual(self.count(AgentEvent, AgentEvent.event_type == "machine.reading.recorded"), 1)
        before = self.count(MachineAbnormality, MachineAbnormality.machine_id == "VMC-01")
        self.run_agent()
        detail = self.client.get(f"{API}/manual/readings/{reading['id']}").json()
        self.assertEqual((detail["status"], detail["result"]["outcome"]), ("Processed", "Normal"))
        self.assertEqual(self.count(MachineAbnormality, MachineAbnormality.machine_id == "VMC-01"), before)
        with self.hub.db.session() as session:
            values = session.scalars(select(SensorReading).where(SensorReading.machine_id == "VMC-01",
                                                                 SensorReading.source.like("Manual - %"))).all()
            self.assertEqual({v.tag for v in values}, {"vibration", "current"})          # nothing invented for missing values
        self.assertEqual(self.count(AuditLog, AuditLog.action == "manual.reading"), 1)

    def test_reading_validation(self):
        self.assertEqual(self.reading(temperature=50).status_code, 422)           # sensor not configured on VMC-01
        self.assertEqual(self.reading(observed_at=(utcnow() + timedelta(hours=1)).isoformat() + "Z", current=5).status_code, 422)
        self.assertEqual(self.reading().status_code, 422)                         # nothing measured
        self.assertEqual(self.reading(operator="", current=5).status_code, 422)
        self.assertEqual(self.reading(machine_id="NOPE-1", current=5).status_code, 404)
        at = when(30)
        self.assertEqual(self.reading(observed_at=at, current=5).status_code, 201)
        self.assertEqual(self.reading(observed_at=at, current=6).status_code, 409)  # duplicate machine + time
        self.assertEqual(self.reading(user="sales", current=5).status_code, 403)
        self.assertEqual(self.reading(user="operator", observed_at=when(20), current=5).status_code, 201)

    def test_abnormal_reading_on_manual_machine_raises_alert_and_ticket(self):
        self.add_machine()                                          # GRD-05, people-fed, vibration max 6.5
        response = self.reading(machine_id="GRD-05", vibration=9.4, state="RUN")
        reading = response.json()["reading"]
        self.run_agent()
        detail = self.client.get(f"{API}/manual/readings/{reading['id']}").json()
        result = detail["result"]
        self.assertEqual(result["outcome"], "Abnormal")
        self.assertIn("state RUN", result["applied"])
        self.assertTrue(any(a["type"] == "SENSOR_THRESHOLD" and a["ticket_no"] for a in result["abnormalities"]))
        with self.hub.db.session() as session:
            self.assertEqual(session.get(MachineStatus, "GRD-05").state, "RUN")

    def test_csv_import_preview_then_store(self):
        rows = ["machine_id,observed_at,state,cycle_time_s,current,operator",
                f"VMC-01,{(utcnow() - timedelta(days=2)).replace(microsecond=0).isoformat()},RUN,55,12,R. Kumar",
                f"VMC-01,{(utcnow() - timedelta(days=1)).replace(microsecond=0).isoformat()},RUN,57,13,R. Kumar",
                f"NOPE-1,{(utcnow() - timedelta(days=1)).replace(microsecond=0).isoformat()},RUN,57,13,R. Kumar"]
        content = base64.b64encode("\n".join(rows).encode()).decode()
        preview = self.post("/manual/readings/import", {"filename": "log.csv", "content_base64": content}).json()
        self.assertEqual((preview["dry_run"], preview["rows_valid"], preview["error_count"]), (True, 2, 1))
        self.assertEqual(preview["errors"][0]["row"], 4)
        self.assertEqual(self.count(MachineReading), 0)                         # preview stores nothing
        self.assertEqual(self.post("/manual/readings/import", {"filename": "log.csv", "content_base64": content,
                                                               "dry_run": False}).status_code, 422)   # errors: nothing stored
        good = base64.b64encode("\n".join(rows[:3]).encode()).decode()
        response = self.post("/manual/readings/import", {"filename": "log.csv", "content_base64": good, "dry_run": False})
        self.assertEqual(response.status_code, 200, response.text)
        self.run_agent()
        with self.hub.db.session() as session:
            stored = session.scalars(select(MachineReading)).all()
            self.assertEqual({(r.data_source, r.status) for r in stored}, {("Imported", "Processed")})
            self.assertEqual(session.scalars(select(ReadingImport)).one().status, "Processed")
            self.assertTrue(all("no live alert" in " ".join(r.result["notes"]) for r in stored))   # history, no alerts
        again = self.post("/manual/readings/import", {"filename": "log.csv", "content_base64": good}).json()
        self.assertEqual((again["rows_valid"], again["rows_skipped_existing"]), (0, 2))


class BreakdownRepairTests(Ag06Case):
    def test_breakdown_is_analysed_ticket_drafted_and_notified(self):
        photo = {"filename": "leak.png", "content_type": "image/png",
                 "data_base64": base64.b64encode(b"\x89PNG fake image bytes").decode()}
        response = self.breakdown(user="operator", attachments=[photo])
        self.assertEqual(response.status_code, 201, response.text)
        report = response.json()["report"]
        self.assertTrue(report["report_no"].startswith("BR-"))
        self.assertEqual(len(report["attachments"]), 1)
        download = self.client.get(f"{API}/attachments/{report['attachments'][0]['id']}", headers=auth("viewer"))
        self.assertIn(download.status_code, (200, 401, 403))
        self.run_agent()
        detail = self.client.get(f"{API}/maintenance/breakdowns/{report['report_no']}").json()
        self.assertEqual((detail["status"], detail["priority"]), ("Processed", "P1"))    # DIE-04 is a critical machine
        analysis = detail["analysis"]
        self.assertTrue(analysis["potential_causes"])
        self.assertIn("hypotheses", analysis["note"])                                    # never a confirmed root cause
        with self.hub.db.session() as session:
            ticket = session.scalars(select(MaintenanceTicket).where(MaintenanceTicket.ticket_no == detail["ticket_no"])).one()
            self.assertIn(ticket.status, ("Draft", "Pending Review"))
            recipients = {n.recipient for n in session.scalars(select(Notification)).all()}
            self.assertTrue({"Maintenance", "Production", "Master"} <= recipients)
        # a second report on the same problem within 4 hours joins the first: no second ticket
        second = self.breakdown(description="Same leak, now dripping on the floor near the shot end").json()["report"]
        self.run_agent()
        detail2 = self.client.get(f"{API}/maintenance/breakdowns/{second['report_no']}").json()
        self.assertEqual((detail2["status"], detail2["duplicate_of"], detail2["ticket_no"]),
                         ("Duplicate", report["report_no"], detail["ticket_no"]))
        self.assertEqual(self.breakdown(user="sales").status_code, 403)
        self.assertEqual(self.breakdown(attachments=[{**photo, "content_type": "application/x-msdownload"}]).status_code, 422)

    def test_repair_progress_needs_approval_and_only_supervisor_closes(self):
        report = self.breakdown().json()["report"]
        self.run_agent()
        ticket_no = self.client.get(f"{API}/maintenance/breakdowns/{report['report_no']}").json()["ticket_no"]
        update = {"status": "In Progress", "inspection_findings": "Seal worn", "technician": "A. Raj"}
        url = f"/maintenance/tickets/{ticket_no}/repair-updates"
        self.assertEqual(self.post(url, update).status_code, 409)                         # not approved yet
        self.assertEqual(self.post(f"/maintenance/tickets/{ticket_no}/review", {"decision": "approve"}, "m.engineer").status_code, 403)
        self.assertEqual(self.post(f"/maintenance/tickets/{ticket_no}/review", {"decision": "approve"}, "m.supervisor").status_code, 200)
        self.assertEqual(self.post(url, update).status_code, 201)
        self.assertEqual(self.post(url, {"status": "Awaiting Spare Parts", "remarks": "waiting"}).status_code, 422)   # parts?
        self.assertEqual(self.post(url, {"status": "Awaiting Spare Parts", "remarks": "Seal kit ordered",
                                         "spare_parts": [{"part": "Cylinder seal kit", "qty": 1}],
                                         "estimated_completion_at": when(-600)}).status_code, 201)
        self.assertEqual(self.post(url, {"status": "Repair Completed", "repair_action": "Seal replaced"}).status_code, 422)
        done = self.post(url, {"status": "Repair Completed", "repair_action": "Seal kit replaced, pressure tested",
                               "verified_cause": "Worn seal", "repair_started_at": when(120), "actual_completion_at": when(5)})
        self.assertEqual(done.status_code, 201, done.text)
        self.run_agent()
        history = self.client.get(f"{API}{url}").json()
        self.assertEqual([u["status"] for u in history["updates"]], ["In Progress", "Awaiting Spare Parts", "Repair Completed"])
        self.assertEqual(history["status"], "Repair Completed")                      # never closed automatically
        self.assertEqual(self.post(f"/maintenance/tickets/{ticket_no}/close", {"note": "ok"}, "m.engineer").status_code, 403)
        self.assertEqual(self.post(f"/maintenance/tickets/{ticket_no}/close", {"note": "Verified"}, "m.supervisor").status_code, 200)
        self.assertEqual(self.post(url, update).status_code, 409)                         # closed


class ActivityReviewReturnTests(Ag06Case):
    def test_maintenance_activity_produces_recommendations_for_approval(self):
        body = {"machine_id": "VMC-02", "maintenance_type": "Preventive", "actual_date": utcnow().date().isoformat(),
                "checklist": [{"item": "Lubrication points", "result": "OK"},
                              {"item": "Belts, chains and couplings", "result": "Not OK", "note": "Belt cracked"}],
                "components_inspected": ["Spindle belt"], "components_replaced": [{"part": "Way wiper", "qty": 2}],
                "observed_abnormalities": "Slight spindle noise at 8000 rpm", "engineer": "A. Raj"}
        self.assertEqual(self.post("/maintenance/activities", body, "operator").status_code, 403)
        future = {**body, "actual_date": (utcnow() + timedelta(days=2)).date().isoformat()}
        self.assertEqual(self.post("/maintenance/activities", future).status_code, 422)
        response = self.post("/maintenance/activities", body)
        self.assertEqual(response.status_code, 201, response.text)
        self.run_agent()
        with self.hub.db.session() as session:
            activity = session.scalars(select(MaintenanceActivity)).one()
            self.assertEqual(activity.status, "Processed")
            recs = session.scalars(select(PreventiveMaintenance).where(PreventiveMaintenance.activity_id == activity.id)).all()
            self.assertGreaterEqual(len(recs), 3)                    # next PM, checklist follow-up, observed abnormality
            self.assertTrue(all(r.status == "Pending Approval" and r.source == "Maintenance record analysis" for r in recs))

    def test_alert_review_feeds_performance_without_changing_thresholds(self):
        with self.hub.db.session() as session:
            before = dict(session.get(Machine, "DIE-01").thresholds)
        first = self.post("/manual/abnormalities", {"machine_id": "DIE-01", "abnormality_type": "ABNORMAL_NOISE",
                                                    "severity": "medium", "description": "Knocking noise at the die"}).json()
        second = self.post("/manual/abnormalities", {"machine_id": "VMC-02", "abnormality_type": "ABNORMAL_NOISE",
                                                     "severity": "medium", "description": "Whine from spindle bearing"}).json()
        a, b = first["abnormality"]["id"], second["abnormality"]["id"]
        review = {"verdict": "false_alarm", "findings": "Noise was from the neighbouring conveyor"}
        self.assertEqual(self.post(f"/maintenance/abnormalities/{a}/review", review, "m.engineer").status_code, 403)
        response = self.post(f"/maintenance/abnormalities/{a}/review", review, "m.supervisor")
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["status"], "Dismissed")
        self.post(f"/maintenance/abnormalities/{b}/review", {"verdict": "true_alert", "findings": "Bearing worn",
                                                             "actual_cause": "Bearing wear"}, "m.supervisor")
        perf = self.client.get(f"{API}/maintenance/alert-performance").json()["overall"]
        self.assertEqual((perf["true_alerts"], perf["false_alarms"], perf["precision_pct"], perf["false_alarm_rate_pct"]),
                         (1, 1, 50.0, 50.0))
        with self.hub.db.session() as session:
            after = session.get(Machine, "DIE-01").thresholds
            self.assertEqual(after, before)
        self.assertEqual(self.count(AuditLog, AuditLog.action == "alert.review"), 2)

    def test_return_to_service_blocked_while_ticket_open_and_confirmed_by_supervisor(self):
        report = self.breakdown(machine_id="DIE-01", failure_code=None).json()["report"]
        self.run_agent()
        ticket_no = self.client.get(f"{API}/maintenance/breakdowns/{report['report_no']}").json()["ticket_no"]
        body = {"machine_id": "DIE-01", "ticket_no": ticket_no, "repair_completed": True, "inspection_results": "Seal OK",
                "test_run_results": "20 shots without leak", "safety_verified": True}
        self.assertEqual(self.post("/maintenance/return-to-service", {**body, "safety_verified": False}).status_code, 422)
        self.assertEqual(self.post("/maintenance/return-to-service", body, "operator").status_code, 403)
        response = self.post("/maintenance/return-to-service", body)
        self.assertEqual(response.status_code, 201, response.text)
        request_no = response.json()["request_no"]
        self.assertEqual(response.json()["blocking_tickets"], [ticket_no])
        decide = f"/maintenance/return-to-service/{request_no}/decide"
        self.assertEqual(self.post(decide, {"decision": "approve"}, "m.engineer").status_code, 403)
        self.assertEqual(self.post(decide, {"decision": "approve"}, "m.supervisor").status_code, 409)   # blocking ticket open
        self.post(f"/maintenance/tickets/{ticket_no}/review", {"decision": "approve"}, "m.supervisor")
        self.post(f"/maintenance/tickets/{ticket_no}/close", {"note": "Verified after test run"}, "m.supervisor")
        approved = self.post(decide, {"decision": "approve", "note": "OK to run"}, "m.supervisor")
        self.assertEqual(approved.status_code, 200, approved.text)
        self.assertEqual(approved.json()["status"], "Approved")
        self.assertEqual(self.count(AuditLog, AuditLog.action == "rts.approve"), 1)
        self.assertEqual(self.count(Attachment), 0)
        self.assertEqual(self.count(BreakdownReport), 1)
