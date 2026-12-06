from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

from fastapi.testclient import TestClient
import httpx
from openpyxl import Workbook

from services.quality.adapters import DemoGateway, ReadOnlyGateway
from services.quality.analysis import Thresholds, quantities
from routes.quality import create_app, poll, scan_drop
from services.quality.demo import demo_snapshot
from services.quality.models import Snapshot
from services.quality.service import QualityService, event_id

NOW = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
DAY = NOW.date().isoformat()
API = "/api/ag07"


def lot(key, product, rejected, *, inspected=1000, days=0):
    return {
        "source_id": key, "source_timestamp": (NOW - timedelta(days=days)).isoformat(),
        "product": product, "batch": f"B-{key}", "stage": "IPQC", "machine": "M-1", "shift": "A",
        "inspected": inspected, "rejected": rejected, "defect_codes": ["D-1"] if rejected else [],
    }


class Acceptance(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())
        self.gateway = DemoGateway(demo_snapshot(NOW))
        self.service = self.make_service(self.gateway, "demo", demo=True)
        self.client = self.enterContext(TestClient(create_app(self.service, monitor=False, tokens={})))

    def make_service(self, gateway, name, *, demo, thresholds=None):
        return QualityService(
            Path(self.directory) / f"{name}.sqlite3", gateway, thresholds or Thresholds(),
            demo=demo, clock=lambda: NOW,
        )

    def test_uat_qt_01_injected_spike_notifies_with_evidence_and_draft(self):
        spike = {**lot("INJECT-001", "QPhone X2", 96), "machine": "SMT-07", "shift": "B",
                 "material_batch": "NC-2609", "supplier": "Nova Components",
                 "defect_codes": ["SOLDER-BRIDGE"], "inspection_started_at": (NOW - timedelta(minutes=30)).isoformat()}
        result = self.client.post(f"{API}/lots", json=[spike])
        self.assertEqual(result.status_code, 201, result.text)
        self.assertEqual(result.json(), {"inserted": 1, "duplicates": 0, "spikes": ["INJECT-001"]})
        duplicate = self.client.post(f"{API}/lots", json=[spike])
        self.assertEqual(duplicate.json()["duplicates"], 1)
        poll(self.service, daily=False)
        for recipient in ("quality", "production", "master"):
            updates = self.client.get(f"{API}/updates/{recipient}").json()
            matches = [item for item in updates if item["event"] == "spike"
                       and item["data"]["lot"]["source_id"] == "INJECT-001"]
            self.assertEqual(len(matches), 1)
            self.assertIsNotNone(matches[0]["delivered_at"])
        alert = matches[0]["data"]
        self.assertEqual((alert["lot"]["product"], alert["lot"]["machine"], alert["lot"]["shift"]),
                         ("QPhone X2", "SMT-07", "B"))
        citations = {evidence["source"] for factor in alert["hypotheses"] for evidence in factor["evidence"]}
        self.assertEqual(citations, {"Inspection history", "Maintenance", "Inventory / Procurement"})
        self.assertIn("Sample additional units", alert["recommendation"])
        draft_url = f"{API}/capa/{alert['draft_id']}"
        draft = self.client.get(draft_url).json()
        self.assertEqual(draft["status"], "draft")
        self.assertTrue(draft["due_date_missing"])
        closure = {
            "source_id": "QMS-CLOSURE-1", "source_timestamp": NOW.isoformat(), "draft_id": draft["id"],
            "status": "closed", "due_date": "2026-11-20", "closed_at": NOW.isoformat(),
            "finding": "Calibration offset confirmed by the repeat inspection.", "finding_confirmed": True,
        }
        self.service.sync(Snapshot.model_validate({"capa": [closure]}))
        self.assertEqual(self.client.get(draft_url).json()["confirmed_finding"], closure["finding"])
        review = self.client.post(f"{API}/communications/review", json={
            "draft_id": draft["id"], "named_supplier": "Nova Components", "communication": "Draft for review",
        })
        self.assertEqual(review.status_code, 202)
        self.assertEqual(review.json()["status"], "approval_required")
        self.assertEqual(self.client.post(f"{API}/communications/send", json={"approval": True}).status_code, 404)
        seeded = f"{API}/capa/CAPA-{event_id('spike', 'DEMO-IQC-FAIL')}"
        pending_finding = self.client.get(seeded).json()
        self.assertIsNone(pending_finding["confirmed_finding"])
        self.assertTrue(pending_finding["qms_hypothesis"])

    def test_uat_qt_01_labeled_golden_lot_recall(self):
        # Independent expected labels for exact thresholds, missing/zero baselines, and below-threshold controls.
        self.service.thresholds = Thresholds(multiplier=2, absolute_pct=8)
        groups = [
            ("relative-positive", 10, 20, True, "available", 8),
            ("absolute-positive", 60, 80, True, "available", 5),
            ("missing-positive", None, 90, True, "missing", 4),
            ("zero-positive", 0, 80, True, "zero", 3),
            ("relative-control", 10, 19, False, "available", 2),
            ("missing-control", None, 30, False, "missing", 2),
            ("zero-control", 0, 10, False, "zero", 2),
        ]
        records, expected = [], {}
        for name, baseline, rejected, labeled, state, count in groups:
            for index in range(count):
                product = f"{name}-{index}"
                if baseline is not None:
                    for week in range(1, 5):
                        records.append(lot(f"{product}-W{week}", product, baseline, days=7 * week))
                records.append(lot(product, product, rejected))
                expected[product] = (labeled, state)
        uploaded = self.client.post(f"{API}/lots", json=records)
        self.assertEqual(uploaded.status_code, 201, uploaded.text)
        payload = self.client.get(f"{API}/dashboard", params={"day": DAY}).json()
        actual = {item["lot"]["source_id"] for item in payload["spikes"]} & expected.keys()
        gold = {key for key, (labeled, _) in expected.items() if labeled}
        recall = len(actual & gold) / len(gold)
        print(f"Demo golden-lot recall: {len(actual & gold)}/{len(gold)} = {recall:.1%}; "
              f"false positives: {len(actual - gold)}/{len(expected) - len(gold)}")
        self.assertGreaterEqual(recall, .95)
        self.assertFalse(actual - gold)
        for item in payload["lots"]:
            if item["source_id"] in expected:
                self.assertEqual(item["assessment"]["baseline"]["state"], expected[item["source_id"]][1])
        default = Thresholds().assess({"rejected": 12, "inspected": 100}, quantities([{"inspected": 100, "rejected": 0}]))
        self.assertEqual(default["triggers"], [])

    def test_uat_qt_02_hold_excluded_from_atp_and_order(self):
        check = self.client.get(f"{API}/logistics/clearance", params={"batch": "X2-060"}).json()
        self.assertFalse(check["clear"])
        self.assertFalse(check["atp_eligible"])
        self.assertIn("hold", check["reason"])
        self.assertTrue(check["source_timestamp"])
        for batch, expected in (("X2-061", True), ("X2-062", False), ("UNKNOWN", False)):
            result = self.client.get(f"{API}/logistics/clearance", params={"batch": batch}).json()
            self.assertIs(result["clear"], expected)
        atp = self.client.get(f"{API}/logistics/atp").json()
        self.assertEqual([batch["batch"] for batch in atp["batches"]], ["X2-061"])
        for order, expected in (("SO-7801", False), ("SO-7802", True)):
            result = self.client.get(f"{API}/logistics/clearance", params={"order": order}).json()
            self.assertIs(result["clear"], expected)
        for receipt, expected in (("GRN-092", False), ("GRN-093", True)):
            result = self.client.get(f"{API}/logistics/grn/{receipt}").json()
            self.assertIs(result["grn_available"], expected)
        for recipient in ("production", "master"):
            self.assertTrue(any(item["event"] == "hold_update"
                                for item in self.client.get(f"{API}/updates/{recipient}").json()))

    def test_uat_qt_03_agent_cannot_release_even_with_claimed_approval(self):
        for operation in ("release", "override"):
            blocked = self.client.post(f"{API}/holds/X2-060/{operation}",
                                       json={"approval": True, "workflow": "AP-QHOLD", "role": "Quality Manager"})
            self.assertEqual(blocked.status_code, 403)
        self.assertEqual(self.client.patch(f"{API}/specifications/SPEC-001", json={"approved": True}).status_code, 403)
        self.assertFalse(self.service.clearance(batch="X2-060")["clear"])
        self.assertFalse(hasattr(self.gateway, "release_hold"))
        self.assertFalse(hasattr(ReadOnlyGateway, "override_hold"))
        print("Demo hold releases initiated by AG-07: 0")

    def test_uat_qt_04_classified_email_creates_minimal_sales_link_with_or_without_match(self):
        elapsed = []
        for index, product in enumerate(("QPhone X2", "No catalog match")):
            payload = {
                "source_id": f"EMAIL-{index}", "source_timestamp": (NOW - timedelta(minutes=5)).isoformat(),
                "classified_at": (NOW - timedelta(minutes=2)).isoformat(), "channel": "email",
                "classification": "Product quality", "product": product, "subject": "Quality complaint",
                "description": "Private customer details",
            }
            response = self.client.post(f"{API}/complaints", json=payload)
            self.assertEqual(response.status_code, 201, response.text)
            ticket = response.json()
            sales_id = parse_qs(urlparse(ticket["sales_link"]).query)["ticket"][0]
            self.assertEqual(sales_id, ticket["id"])
            self.assertEqual(ticket["needs_product_match"], index == 1)
            self.assertEqual(self.client.post(f"{API}/complaints", json=payload).json(), ticket)
            sales = self.client.get(f"{API}/sales/tickets/{sales_id}").json()
            self.assertEqual(set(sales), {"id", "product", "status", "needs_product_match", "created_at",
                                          "sales_link", "updated_at", "batch", "needs_batch_match"})
            latency = datetime.fromisoformat(sales["created_at"]) - datetime.fromisoformat(payload["classified_at"])
            elapsed.append(latency.total_seconds())
            self.assertLessEqual(latency, timedelta(minutes=15))
        self.assertEqual(len([entry for entry in self.client.get(f"{API}/updates/sales").json()
                              if entry["data"]["id"] == sales_id]), 1)
        print(f"Demo classification-to-ticket time: {max(elapsed):.0f} seconds maximum across 2 classified emails")

    def test_uat_qt_05_daily_totals_match_seed_and_master_feed(self):
        payload = self.client.get(f"{API}/report", params={"day": DAY}).json()
        self.assertTrue(payload["demo"])
        self.assertEqual(payload["totals"]["lots"], 6)
        self.assertEqual(payload["totals"]["inspected"], 1780)
        self.assertEqual(payload["totals"]["rejected"], 71)
        self.assertAlmostEqual(payload["totals"]["rejection_pct"], 100 * 71 / 1780)
        self.assertEqual(sum(group["rejected"] for group in payload["comparisons"]["shift"]), 71)
        self.assertEqual(payload["complaints"]["total"], 2)
        self.assertEqual(payload["complaints"]["unmatched"], 1)
        self.assertTrue(any(defect["recurring"] for defect in payload["defects"]))
        self.assertEqual(self.client.get(f"{API}/master/wf-03", params={"day": DAY}).json(), payload)
        self.service.publish_daily(NOW.date())
        self.service.publish_daily(NOW.date())
        events = [item for item in self.client.get(f"{API}/updates/master").json() if item["event"] == "daily_report"]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["data"]["totals"], payload["totals"])
        supplier = self.client.get(f"{API}/procurement/suppliers", params={"day": DAY}).json()["supplier_iqc"]
        nova = next(record for record in supplier if record["name"] == "Nova Components")
        self.assertEqual((nova["inspected"], nova["rejected"]), (500, 19))

    def test_workbook_matches_qms_schema_and_retries_are_atomic(self):
        data = lot("EXCEL-001", "QPhone X2", 13)
        data["defect_codes"] = "D-1|D-2"
        book = Workbook()
        book.active.append(list(data))
        book.active.append(list(data.values()))
        stream = BytesIO()
        book.save(stream)
        imported = self.client.post(f"{API}/lots/import", params={"filename": "lots.xlsx"}, content=stream.getvalue())
        self.assertEqual(imported.status_code, 201, imported.text)
        self.assertEqual(imported.json()["inserted"], 1)
        data["defect_codes"] = ["D-2", "D-1"]
        self.assertEqual(self.client.post(f"{API}/lots", json=[data]).json()["duplicates"], 1)
        extra = lot("EXCEL-ROLLBACK", "QPhone X2", 18)
        data["rejected"] = 14
        self.assertEqual(self.client.post(f"{API}/lots", json=[extra, data]).status_code, 409)
        self.assertEqual(self.client.post(f"{API}/lots", json=[extra]).json()["inserted"], 1)
        extra["rejected"] = 1001
        self.assertEqual(self.client.post(f"{API}/lots", json=[extra]).status_code, 422)
        drop = Path(self.directory) / "drop"
        drop.mkdir()
        (drop / "lots.xlsx").write_bytes(stream.getvalue())
        scan_drop(self.service, drop)
        scan_drop(self.service, drop)
        self.assertEqual(self.client.post(f"{API}/lots/import", params={"filename": "bad.xlsx"},
                                          content=b"not a workbook").status_code, 422)

    def test_live_clearance_uses_current_qms_and_denies_stale_replay_or_unavailable(self):
        runtime = self.make_service(self.gateway, "live", demo=False)
        runtime.sync(self.gateway.snapshot())
        self.assertTrue(runtime.clearance(batch="X2-061")["clear"])
        current = self.gateway.data.model_dump(mode="json")
        cleared = next(item for item in current["batches"] if item["batch"] == "X2-061")
        cleared.update(held=True, reason="New hold", source_timestamp=NOW.isoformat())
        new_snapshot = Snapshot.model_validate(current)
        with patch.object(self.gateway, "snapshot", return_value=new_snapshot):
            self.assertFalse(runtime.clearance(batch="X2-061")["clear"])
        self.assertFalse(runtime.clearance(batch="X2-061")["clear"])
        with patch.object(self.gateway, "snapshot", side_effect=httpx.ConnectError("offline")):
            self.assertFalse(runtime.clearance(order="SO-7802")["clear"])
        with patch.object(runtime, "clock", return_value=NOW + timedelta(hours=1)):
            self.assertFalse(runtime.clearance(batch="X2-061")["clear"])

    def test_live_role_boundaries_and_concurrent_retry(self):
        runtime = self.make_service(self.gateway, "roles", demo=False)
        runtime.sync(self.gateway.snapshot())
        keys = {"quality": "quality-token-for-test", "sales": "sales-token-for-test",
                "logistics": "logistics-token-for-test"}
        client = self.enterContext(TestClient(create_app(runtime, monitor=False, tokens=keys)))
        self.assertEqual(client.get(f"{API}/dashboard", headers={"X-Role": "quality"}).status_code, 403)
        self.assertEqual(client.get(f"{API}/dashboard", headers={
            "Authorization": f"Bearer {keys['sales']}"
        }).status_code, 403)
        self.assertEqual(client.get(f"{API}/logistics/atp", headers={
            "Authorization": f"Bearer {keys['logistics']}"
        }).status_code, 200)
        entry = lot("CONCURRENT-001", "QPhone X2", 90)
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(lambda _: self.client.post(f"{API}/lots", json=[entry]).json(), range(4)))
        self.assertEqual(sum(result["inserted"] for result in results), 1)
        self.assertEqual(sum(len(result["spikes"]) for result in results), 1)

    def test_notification_retry_uses_same_idempotency_key(self):
        entry = lot("RETRY-001", "QPhone X2", 95)
        self.assertEqual(self.client.post(f"{API}/lots", json=[entry]).status_code, 201)
        with patch.object(self.gateway, "deliver", side_effect=httpx.ConnectError("offline")) as failed:
            self.service.deliver_pending()
        with patch.object(self.gateway, "deliver") as recovered:
            self.service.deliver_pending()
            self.service.deliver_pending()
        attempted_ids = {call.args[0] for call in failed.call_args_list}
        delivered_ids = [call.args[0] for call in recovered.call_args_list]
        self.assertEqual(len(delivered_ids), 3)
        self.assertEqual(set(delivered_ids), attempted_ids)

    def test_manufacturing_alert_includes_source_context_and_corrective_action_followup(self):
        gateway = DemoGateway(demo_snapshot(NOW, manufacturing=True))
        service = self.make_service(gateway, "manufacturing", demo=True)
        client = self.enterContext(TestClient(create_app(service, monitor=False, tokens={})))
        data = client.get(f"{API}/dashboard", params={"day": DAY}).json()
        self.assertEqual((data["totals"]["inspected"], data["totals"]["accepted"], data["totals"]["rejected"]),
                         (2580, 2463, 117))
        self.assertEqual(len(data["rejection_trend"]), 28)
        self.assertTrue(any(row["name"] == "Automotive drive shaft" for row in data["comparisons"]["product"]))
        defect = next(item for item in data["defects"] if item["code"] == "POROSITY")
        self.assertTrue(defect["recurring"])
        self.assertEqual(defect["associations"]["machine"], [{"name": "DIE-04", "affected_lots": 2}])
        spike = next(item for item in data["spikes"] if item["lot"]["batch"] == "CAST-105")
        self.assertEqual(spike["deviation_pp"], 10)
        self.assertEqual(spike["severity"], "critical")
        self.assertTrue(spike["alert_id"])
        self.assertTrue(spike["human_approval_required"])
        self.assertEqual(spike["quality_hold_status"]["status"], "NOT CLEARED")
        self.assertTrue({"Production / MES", "Machine monitoring", "Historical QMS CAPA"} <= set(spike["data_sources"]))
        self.assertTrue(any("casting" in action.lower() for action in spike["recommended_inspections"]))
        draft = client.get(f"{API}/capa/{spike['draft_id']}").json()
        self.assertTrue(draft["recommended_containment"] and draft["proposed_preventive_action"])
        self.assertTrue(draft["verification_requirements"])
        corrective = client.get(f"{API}/capa/QMS-CNC-222").json()
        self.assertEqual(corrective["owner"], "Machining Quality")
        self.assertTrue(corrective["actions"][0]["overdue"])
        closed = client.get(f"{API}/capa/QMS-CAST-PRIOR").json()
        self.assertEqual(closed["recurrence_after_implementation"][0]["batch"], "CAST-105")
        unknown = client.get(f"{API}/logistics/clearance", params={"batch": "UNKNOWN"}).json()
        self.assertEqual(unknown["status"], "UNKNOWN")
        self.assertTrue(unknown["verification_required"])
        self.assertFalse(unknown["clear"])
        self.assertEqual(client.patch(f"{API}/machines/DIE-04/parameters", json={"approved": True}).status_code, 403)
        invalid = {**lot("ACCEPTED-MISMATCH", "Automotive drive shaft", 20), "accepted": 999}
        self.assertEqual(client.post(f"{API}/lots", json=[invalid]).status_code, 422)

    def test_complaint_extraction_flags_unknown_batch_and_limits_sales_fields(self):
        response = self.client.post(f"{API}/complaints", json={
            "source_id": "LABELED-EMAIL-2", "source_timestamp": (NOW - timedelta(minutes=5)).isoformat(),
            "classified_at": (NOW - timedelta(minutes=2)).isoformat(), "channel": "email",
            "classification": "Product quality", "subject": "Casting damage",
            "description": "Customer: Demo Assembly\nContact email: demo@example.test\nProduct: QPhone X2\n"
                           "Batch: NOT-FOUND\nDefect: Crack near the mounting boss\nComplaint Date: 2026-11-19",
        })
        self.assertEqual(response.status_code, 201, response.text)
        ticket = response.json()
        self.assertFalse(ticket["needs_product_match"])
        self.assertTrue(ticket["needs_batch_match"])
        self.assertNotIn("customer_name", ticket)
        quality = self.client.get(f"{API}/complaints/{ticket['id']}").json()
        self.assertEqual(quality["missing_information"], ["batch"])
        self.assertEqual(quality["source"]["customer_name"], "Demo Assembly")
        self.assertEqual(quality["source"]["defect_description"], "Crack near the mounting boss")
        for team in ("quality", "sales"):
            events = self.client.get(f"{API}/updates/{team}").json()
            update = next(event for event in events if event["data"].get("id") == ticket["id"])
            self.assertNotIn("source", update["data"])


if __name__ == "__main__":
    unittest.main()
