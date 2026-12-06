"""Two-agent scope and external department integrations.

Only AG-06 and AG-07 run as internal agents. Production, Master, Logistics, Procurement and Sales are external:
they receive AG-06 / AG-07 information through the persistent event feed, department notifications and read-only
endpoints. Guardrail endpoints (reschedule, dispatch override, supplier block, customer send) are always refused.
"""
from fastapi.testclient import TestClient

from routes.quality import create_app
from routes.hub import install
from services.models import Agent, AgentConfiguration, AgentEvent, AuditLog, Notification, SupplierQualityFlag
from services.workers import WorkerSet, execute

from test_hub import API, HubCase, auth

REMOVED = ("MASTER", "PRODUCTION", "LOGISTICS", "PROCUREMENT", "SALES")


class IntegrationCase(HubCase):
    def setUp(self):
        super().setUp()
        self.client = self.enterContext(TestClient(install(
            create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
            hub_factory=lambda s, q: self.hub)))


class TwoAgentScopeTests(IntegrationCase):
    def test_only_ag06_and_ag07_are_internal_agents_with_workers(self):
        self.assertEqual(set(self.hub.agents), {"AG-06", "AG-07"})
        self.assertEqual({w.agent_id for w in WorkerSet(self.hub).agents}, {"AG-06", "AG-07"})
        agents = self.client.get(f"{API}/agents").json()
        self.assertEqual([a["id"] for a in agents], ["AG-06", "AG-07"])
        for agent_id in REMOVED:
            self.assertEqual(self.client.post(f"{API}/agents/{agent_id}/run-now", headers=auth("admin")).status_code, 404)

    def test_leftover_agent_rows_are_retired_not_deleted(self):
        with self.hub.db.session() as session:
            session.add(Agent(id="SALES", name="Sales Order Status Agent", department="Sales", counters={},
                              system_prompt="", tools=[], permissions=[]))
        hub = self.make_hub()                                            # restart re-seeds agents
        with hub.db.session(readonly=True) as session:
            row = session.get(Agent, "SALES")
            self.assertEqual((row.status, row.paused), ("Retired", True))  # history kept, never runs
        self.assertNotIn("SALES", hub.agents)

    def test_removed_settings_moved_to_ag06_and_ag07(self):
        with self.hub.db.session(readonly=True) as session:
            keys = {(r.agent_id, r.key) for r in session.query(AgentConfiguration).all()}
        self.assertTrue({("AG-06", "utilisation_floor_pct"), ("AG-07", "supplier_iqc_threshold_pct")} <= keys)
        self.assertFalse({k for k in keys if k[0] in REMOVED})
        editable = {(e["agent_id"], e["key"]) for e in self.client.get(f"{API}/settings").json()["editable"]}
        self.assertIn(("AG-06", "downtime_hours_7d"), editable)


class ExternalContractTests(IntegrationCase):
    def test_master_underperforming_and_briefing_from_ag06_data(self):          # UAT-MN-05 contract preserved
        self.combined()
        under = self.client.get(f"{API}/master/underperforming").json()
        vmc = next(m for m in under["machines"] if m["machine_id"] == "VMC-03")
        self.assertTrue(any("Cycle time" in r for r in vmc["reasons"]))
        self.assertIn("AG-06", under["source"])
        briefing = self.client.get(f"{API}/master/briefing").json()
        self.assertEqual([a["id"] for a in briefing["agents"]], ["AG-06", "AG-07"])
        self.assertGreaterEqual(briefing["headline"]["underperforming_machines"], 1)
        self.assertEqual(self.count(AgentEvent, AgentEvent.event_type == "maintenance.underperforming.reported"), 1)

    def test_production_impact_lists_work_orders_without_invented_estimates(self):
        self.combined()
        report = self.client.get(f"{API}/integrations/production/impact/VMC-03").json()
        self.assertIn("WO-5105", [w["work_order_id"] for w in report["affected_work_orders"]])
        self.assertIsNone(report["estimated_repair_minutes"])
        self.assertIn("not estimated", report["estimated_repair_source"])
        self.assertEqual(self.client.get(f"{API}/integrations/production/impact/NOPE").status_code, 404)
        with self.hub.db.session(readonly=True) as session:
            self.assertTrue(session.query(Notification).filter_by(recipient="Production").count())

    def test_logistics_clearance_never_dispatches_held_or_unknown_batches(self):
        self.combined()
        board = self.client.get(f"{API}/integrations/logistics/clearance").json()["batches"]
        cast = next(b for b in board if b["batch_id"] == "CAST-105")
        self.assertEqual(cast["status"], "NOT CLEARED")
        self.assertTrue(all(b["dispatch_eligible"] == (b["status"] == "CLEARED") for b in board))
        with self.hub.db.session(readonly=True) as session:
            self.assertTrue(session.query(Notification).filter_by(recipient="Logistics").count())

    def test_ag07_flags_supplier_statistics_for_procurement(self):
        with self.hub.db.session() as session:
            session.query(AgentConfiguration).filter_by(agent_id="AG-07", key="supplier_iqc_threshold_pct").one().value = 3
        execute(self.hub, "AG-07", "test")
        execute(self.hub, "AG-07", "test")                               # idempotent: one flag per supplier per day
        with self.hub.db.session(readonly=True) as session:
            flags = session.query(SupplierQualityFlag).all()
            self.assertEqual([(f.supplier, f.rejection_pct) for f in flags], [("Nova Components", 3.8)])
            self.assertEqual(session.query(Notification).filter_by(recipient="Procurement").count(), 1)
        self.assertEqual(self.count(AgentEvent, AgentEvent.event_type == "quality.supplier.flagged",
                                    AgentEvent.source_agent == "AG-07"), 1)
        data = self.client.get(f"{API}/integrations/procurement/suppliers").json()
        flag = data["flags"][0]
        self.assertEqual(self.client.post(f"{API}/integrations/procurement/suppliers/flags/{flag['id']}/review",
                                          json={"note": "audit planned"}, headers=auth("sales")).status_code, 403)
        reviewed = self.client.post(f"{API}/integrations/procurement/suppliers/flags/{flag['id']}/review",
                                    json={"note": "audit planned"}, headers=auth("procurement"))
        self.assertEqual(reviewed.json()["status"], "Reviewed")

    def test_sales_gets_filtered_complaint_status_only(self):
        self.combined()
        self.hub.simulator.trigger("customer_complaint")
        self.cycles(1)
        self.assertEqual(self.client.get(f"{API}/integrations/sales/complaints").status_code, 200)   # viewer: view.complaints
        rows = self.client.get(f"{API}/integrations/sales/complaints", headers=auth("sales")).json()
        self.assertTrue(rows)
        for row in rows:
            self.assertFalse({"defect", "subject", "classification", "linked_capa_id", "linked_spike_id"} & set(row))
        with self.hub.db.session(readonly=True) as session:
            self.assertTrue(session.query(Notification).filter_by(recipient="Sales").count())
        self.assertGreaterEqual(self.count(AgentEvent, AgentEvent.event_type == "quality.complaint.status"), 1)

    def test_event_feed_serves_ag06_ag07_events_with_a_cursor(self):
        self.combined()
        first = self.client.get(f"{API}/integrations/events?limit=5").json()
        self.assertEqual(len(first["events"]), 5)
        self.assertTrue(all(e["source_agent"] in {"AG-06", "AG-07"} for e in first["events"]))
        nxt = self.client.get(f"{API}/integrations/events?after_id={first['last_id']}&types=machine.down").json()
        self.assertTrue(all(e["id"] > first["last_id"] and e["type"] == "machine.down" for e in nxt["events"]))
        contracts = self.client.get(f"{API}/integrations").json()
        self.assertEqual(contracts["internal_agents"], ["AG-06", "AG-07"])
        self.assertEqual({c["department"] for c in contracts["contracts"]},
                         {"Production", "Master", "Logistics", "Procurement", "Sales"})

    def test_forbidden_external_actions_are_refused_and_audited(self):
        for path in ("production/work-orders/WO-5105/reschedule", "logistics/dispatch/CAST-105/release",
                     "procurement/suppliers/Nova%20Components/block", "sales/alerts/1/send"):
            self.assertEqual(self.client.post(f"{API}/{path}", headers=auth("admin")).status_code, 403, path)
        with self.hub.db.session(readonly=True) as session:
            refused = {row for row, in session.query(AuditLog.action).filter(AuditLog.allowed.is_(False))}
        self.assertTrue({"workorder.reschedule", "dispatch.override", "supplier.block", "customer.send"} <= refused)

    def test_removed_agent_endpoints_are_gone(self):
        for path in ("production/risks", "logistics/dispatch", "procurement/suppliers", "sales/orders", "sales/alerts"):
            self.assertEqual(self.client.get(f"{API}/{path}", headers=auth("admin")).status_code, 404, path)
        self.assertEqual(self.client.post(f"{API}/master/impact/VMC-03", headers=auth("admin")).status_code, 404)
