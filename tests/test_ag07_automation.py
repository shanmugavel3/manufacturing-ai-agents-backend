from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import httpx

from services.quality.adapters import DemoGateway
from services.quality.ai import LocalAnalyst
from services.quality.analysis import Thresholds
from routes.quality import create_app, poll
from services.quality.automation import Automation
from services.quality.demo import demo_snapshot
from services.quality.models import InspectionLot
from services.quality.service import QualityService


API = "/api/ag07"
NOW = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)


class AutomationTests(unittest.TestCase):
    def setUp(self):
        self.folder = self.enterContext(TemporaryDirectory())
        self.path = Path(self.folder) / "automation.sqlite3"
        self.now = NOW
        self.gateway = DemoGateway(demo_snapshot(NOW, manufacturing=True))
        self.service = self.runtime()

    def runtime(self, analyst=None, demo=True):
        return QualityService(self.path, self.gateway, Thresholds(), demo=demo,
                              clock=lambda: self.now, analyst=analyst)

    def read(self, kind, key):
        with self.service.store.connect() as db:
            return self.service.store.get(db, kind, key)

    def wait_for(self, read):
        deadline = monotonic() + 8
        while monotonic() < deadline:
            result = read()
            if result:
                return result
            sleep(.04)
        self.fail("Background automation did not complete")

    def inspection(self, key, rejected, at=None):
        return {
            "source_id": key, "source_timestamp": (at or self.now).isoformat(),
            "product": "QPhone X2", "batch": "X2-060", "machine": "SMT-07", "shift": "B",
            "stage": "IPQC", "inspected": 1000, "rejected": rejected,
            "defect_codes": ["SOLDER-BRIDGE"] if rejected else [],
        }

    def test_backend_worker_runs_without_dashboard_and_wakes_for_incoming_records(self):
        with TestClient(create_app(self.service, tokens={})) as client:
            self.wait_for(lambda: Automation(self.service, 60).view()["history"])
            self.assertIsNotNone(self.read("investigation", "DEMO-CAST-SPIKE"))
            normal = client.post(API + "/lots", json=[self.inspection("AUTO-NORMAL", 5)])
            self.assertEqual(normal.json()["spikes"], [])
            self.assertEqual(self.read("assessment", "AUTO-NORMAL")["classification"], "Normal")
            abnormal = client.post(API + "/lots", json=[self.inspection("AUTO-SPIKE", 120)])
            self.assertEqual(abnormal.json()["spikes"], ["AUTO-SPIKE"])
            investigation = self.wait_for(lambda: self.read("investigation", "AUTO-SPIKE"))
            self.assertTrue(investigation["observations"])
            self.assertEqual(client.post(API + "/automation/pause").json()["status"], "Paused")
            reply = client.post(API + "/complaints/inbox", json={
                "source_id": "AUTO-EMAIL", "source_timestamp": (self.now - timedelta(minutes=3)).isoformat(),
                "channel": "email", "subject": "Casting defect",
                "description": "Product: Aluminium pump housing\nBatch: CAST-105\nDefect: Surface crack",
            })
            key = reply.json()["message_id"]
            self.assertIsNone(self.read("complaint_classification", key))
            self.assertEqual(client.post(API + "/automation/run-now").status_code, 202)
            result = self.wait_for(lambda: self.read("complaint_classification", key))
            self.assertEqual(result["classification"], "Product quality")
            ticket = client.get(API + "/complaints/" + result["ticket_id"]).json()
            self.assertEqual(ticket["batch"], "CAST-105")
            self.assertTrue(ticket["related_spikes"])
            self.assertEqual(client.get(API + "/automation").json()["status"], "Paused")
        restarted = self.runtime()
        self.assertEqual(Automation(restarted, 60).view()["status"], "Paused")
        with TestClient(create_app(restarted, tokens={})) as client:
            before = client.get(API + "/automation").json()["investigations_completed"]
            client.post(API + "/automation/resume")
            self.wait_for(lambda: client.get(API + "/automation").json()["status"] == "Running")
            self.assertEqual(client.get(API + "/automation").json()["investigations_completed"], before)

    def test_failed_model_keeps_lot_and_retries_without_recreating_capa(self):
        self.service.sync(self.gateway.snapshot())
        self.service.intake_lots([InspectionLot.model_validate(self.inspection("RETRY-AI", 120))], "QMS API")
        spike = self.read("spike", "RETRY-AI")
        with patch.object(self.service.analyst, "investigate", side_effect=httpx.ConnectError("offline")):
            self.assertGreater(poll(self.service, daily=False)["analysis_failures"], 0)
        self.assertIsNotNone(self.read("lot", "RETRY-AI"))
        self.assertIsNotNone(self.read("draft", spike["draft_id"]))
        self.assertIsNone(self.read("investigation", "RETRY-AI"))
        self.now += timedelta(seconds=31)
        rebuilt = self.runtime(LocalAnalyst())
        poll(rebuilt, daily=False)
        poll(rebuilt, daily=False)
        self.assertIsNotNone(self.read("investigation", "RETRY-AI"))
        counts = Automation(rebuilt, 60).view()
        self.assertEqual(counts["capa_drafts"], counts["spikes_detected"])

    def test_newer_lot_revision_is_saved_without_another_draft(self):
        self.service.sync(self.gateway.snapshot())
        self.service.intake_lots([InspectionLot.model_validate(self.inspection("REV-01", 120))], "QMS API")
        self.now += timedelta(minutes=5)
        corrected = InspectionLot.model_validate(self.inspection("REV-01", 115))
        result = self.service.intake_lots([corrected], "QMS API")
        self.assertEqual(result["updated"], 1)
        self.assertEqual(result["spikes"], [])
        self.assertEqual(self.read("lot", "REV-01")["rejected"], 115)
        self.assertEqual(self.service.intake_lots([corrected], "QMS API")["duplicates"], 1)

    def test_simulated_cast_105_runs_with_exact_baseline_and_hold(self):
        self.service.sync(self.gateway.snapshot())
        agent = Automation(self.service, 60, simulator_seconds=120)
        agent.run(lambda: (agent.simulate(), poll(self.service, daily=False))[1])
        spike = next(item for item in self.service.report(self.now.date())["spikes"]
                     if item["lot"]["source_id"] == "DEMO-METAL-CAST-105")
        self.assertEqual((spike["rate_pct"], spike["baseline"]["rejection_pct"], spike["relative_threshold_pct"],
                          spike["spike_magnitude"]), (12, 2, 4, 6))
        self.assertEqual(spike["quality_hold_status"]["status"], "NOT CLEARED")
        self.assertTrue(spike["ai_investigation"]["observations"])
        audit = agent.view()["audit"]
        self.assertTrue(any(event["action"] == "investigation_completed" for event in audit))

    def test_management_can_observe_but_cannot_control_agent(self):
        live = self.runtime(demo=False)
        tokens = {"quality": "quality-control-token", "master": "master-readonly-token"}
        with TestClient(create_app(live, monitor=False, tokens=tokens)) as client:
            headers = {"Authorization": "Bearer " + tokens["master"]}
            self.assertFalse(client.get(API + "/automation", headers=headers).json()["can_control"])
            self.assertEqual(client.post(API + "/automation/pause", headers=headers).status_code, 403)
