"""'Every notification' email addresses: all severities, one email per event, from Settings or HUB_EMAIL_ALL_TO;
and new items entered in the hub (machines, readings, breakdowns, maintenance) raise notifications that are emailed."""
import os
from unittest import mock

from services import mailer
from services.models import EmailOutbox, Notification

from test_ag06_records import Ag06Case
from test_email import SMTP, EmailCase, FakeSMTP
from test_hub import API, auth
from test_manual_entry import NEW_MACHINE

WATCHER = "plant.watch@plant.example"


class EveryNotificationTests(EmailCase):
    def test_every_severity_once_per_event_even_for_several_departments(self):
        saved = self.route(all_to=[WATCHER, WATCHER.upper()]).json()
        self.assertEqual(saved["all_to"], [WATCHER])                                    # de-duplicated
        self.notify(severity="info", key="low")                                         # below the department floor
        with self.hub.db.session() as session:
            from services import bus
            bus.notify(session, ["Maintenance", "Production", "Master"], "DIE-02 down", "Stopped", source="AG-06",
                       dedupe_key="down", severity="critical")
            rows = session.query(EmailOutbox).order_by(EmailOutbox.id).all()
            watcher = [r for r in rows if r.to_address == WATCHER]
            self.assertEqual(len(watcher), 2)                                           # one per event, not per department
            self.assertEqual({r.department for r in watcher}, {"All notifications"})
            self.assertEqual(sorted(r.to_address for r in rows if r.to_address != WATCHER),
                             ["maint.lead@plant.example"])                              # department routing still applies
        self.assertEqual(mailer.dispatch(self.hub)["sent"], 3)

    def test_address_in_both_lists_gets_one_email_and_switch_off_stops_settings_list(self):
        self.route(all_to=["maint.lead@plant.example"])
        self.notify(key="both")
        self.assertEqual(self.count(EmailOutbox), 1)
        self.route(enabled=False, all_to=[WATCHER])
        self.notify(key="off")
        self.assertEqual(self.count(EmailOutbox), 1)

    def test_env_addresses_get_everything_and_bad_entries_are_ignored(self):
        with mock.patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": f"{WATCHER}, not-an-address"}):
            data = self.client.get(f"{API}/email/config", headers=auth("admin")).json()
            self.assertEqual(data["all_to_env"], [WATCHER])
            self.assertIn("HUB_EMAIL_ALL_TO", [e["name"] for e in data["environment"]])
            self.notify(severity="info", key="env")                                     # routing switched off, info
        with self.hub.db.session() as session:
            self.assertEqual([r.to_address for r in session.query(EmailOutbox).all()], [WATCHER])

    def test_saving_settings_does_not_store_env_addresses(self):
        with mock.patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": WATCHER}):
            self.route()
            data = self.client.get(f"{API}/email/config", headers=auth("admin")).json()
        self.assertEqual(data["all_to"], [])


    def test_env_lists_send_one_email_with_to_and_cc(self):
        env = {"HUB_EMAIL_ALL_TO": '["boss@plant.example", "lead@plant.example", "boss@plant.example"]',
               "HUB_EMAIL_ALL_CC": "qa.head@plant.example, lead@plant.example; bad-address"}
        with mock.patch.dict(os.environ, env):
            data = self.client.get(f"{API}/email/config", headers=auth("admin")).json()
            self.assertEqual(data["all_to_env"], ["boss@plant.example", "lead@plant.example"])     # JSON array, de-duplicated
            self.assertEqual(data["all_cc_env"], ["qa.head@plant.example"])                         # not repeated from To
            self.assertIn("HUB_EMAIL_ALL_CC", [e["name"] for e in data["environment"]])
            with self.hub.db.session() as session:
                from services import bus
                bus.notify(session, ["Maintenance", "Production"], "DIE-02 down", "Stopped", source="AG-06",
                           dedupe_key="grp", severity="info")
                [row] = session.query(EmailOutbox).all()                                            # one email per event
                self.assertEqual(row.to_addresses, "boss@plant.example, lead@plant.example")
                self.assertEqual(row.cc_addresses, "qa.head@plant.example")
            FakeSMTP.sent.clear()
            with mock.patch("services.mailer.smtplib.SMTP", FakeSMTP):
                self.assertEqual(mailer.dispatch(self.hub)["sent"], 1)
        [message] = FakeSMTP.sent
        self.assertEqual(message["To"], "boss@plant.example, lead@plant.example")
        self.assertEqual(message["Cc"], "qa.head@plant.example")
        self.assertIn("Raised by agent: Maintenance Agent", message.get_content())

    def test_cc_only_becomes_the_recipients(self):
        with mock.patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": "", "HUB_EMAIL_ALL_CC": "qa.head@plant.example"}):
            self.notify(severity="info", key="cconly")
        with self.hub.db.session() as session:
            [row] = session.query(EmailOutbox).all()
            self.assertEqual((row.to_address, row.cc_addresses), ("qa.head@plant.example", None))


    def test_slow_smtp_server_does_not_block_saving(self):
        """Gmail takes seconds per email: while one is being sent, other people's saves must not wait for it."""
        import threading
        from services.models import AuditLog
        hub, results = self.hub, {}

        def write():
            with hub.db.session() as session:
                session.add(AuditLog(actor="test", action="save.during.send", allowed=True, details={}))
            results["saved"] = True

        class SlowSMTP(FakeSMTP):
            def send_message(self, message):
                saver = threading.Thread(target=write, daemon=True)
                saver.start()
                saver.join(timeout=5)                   # with the write lock held during sending this would hang
                results["during_send"] = results.get("saved", False)
                super().send_message(message)

        with mock.patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": WATCHER}):
            self.notify(severity="info", key="slow")
        with mock.patch("services.mailer.smtplib.SMTP", SlowSMTP):
            self.assertEqual(mailer.dispatch(self.hub)["sent"], 1)
        self.assertTrue(results["during_send"], "a save made while an email was being sent finished at once")


class NewItemNotificationTests(Ag06Case):
    def setUp(self):
        super().setUp()
        FakeSMTP.sent = []
        self.enterContext(mock.patch.object(mailer.smtplib, "SMTP", FakeSMTP))
        self.hub.smtp = SMTP
        self.enterContext(mock.patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": WATCHER}))

    def titles(self):
        with self.hub.db.session() as session:
            return [n.title for n in session.query(Notification).order_by(Notification.id)]

    def test_new_items_are_notified_and_emailed(self):
        self.assertEqual(self.add_machine().status_code, 201)
        self.assertEqual(self.reading(cycle_time_s=31).status_code, 201)
        self.assertEqual(self.breakdown().status_code, 201)
        titles = self.titles()
        self.assertIn(f"New machine added: {NEW_MACHINE['id']}", titles)
        self.assertIn("New reading: VMC-01", titles)
        self.assertTrue(any(t.startswith("Machine down / breakdown reported: DIE-04") for t in titles))
        with self.hub.db.session() as session:
            down = session.query(Notification).filter(Notification.title.like("Machine down%")).first()
            self.assertEqual(down.severity, "critical")
            to_watcher = session.query(EmailOutbox).filter_by(to_address=WATCHER).count()
        self.assertEqual(to_watcher, 3)                                                 # one per new item
        self.run_agent()                                                                # AG-06 analysis adds its own alerts
        with self.hub.db.session() as session:
            self.assertGreater(session.query(EmailOutbox).filter_by(to_address=WATCHER).count(), 3)
