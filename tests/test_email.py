"""Email configuration tests: department routing, SMTP delivery with retries, guardrails and audit.

A fake SMTP server records messages, so no network is used.
"""
import os
from unittest.mock import patch

from fastapi.testclient import TestClient

from routes.quality import create_app
from services import bus, mailer
from routes.hub import install
from services.mailer import SmtpSettings
from services.models import AuditLog, EmailOutbox, Notification

from test_hub import API, HubCase, auth

SMTP = SmtpSettings(host="smtp.plant.example", port=587, username="ai-hub@plant.example", password="s3cret-app-pass",
                    sender="Manufacturing AI Hub <ai-hub@plant.example>", allowed_domains=("plant.example",))


class FakeSMTP:
    sent = []
    fail_with = None

    def __init__(self, host, port, timeout=None, **_):
        self.host, self.port = host, port

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def ehlo(self):
        pass

    def starttls(self, context=None):
        pass

    def login(self, user, password):
        self.login_as = (user, password)

    def send_message(self, message):
        if FakeSMTP.fail_with:
            raise FakeSMTP.fail_with
        FakeSMTP.sent.append(message)


class EmailCase(HubCase):
    def setUp(self):
        # the developer's backend/.env may list real "every notification" addresses: tests never use them
        self.enterContext(patch.dict(os.environ, {"HUB_EMAIL_ALL_TO": "", "HUB_EMAIL_ALL_CC": ""}))
        super().setUp()
        FakeSMTP.sent, FakeSMTP.fail_with = [], None
        self.enterContext(patch.object(mailer.smtplib, "SMTP", FakeSMTP))
        self.hub.smtp = SMTP
        self.client = self.enterContext(TestClient(install(
            create_app(self.quality_service, tokens={}), settings=self.settings, start_workers=False,
            hub_factory=lambda s, q: self.hub)))

    def route(self, **overrides):
        body = {"enabled": True, "min_severity": "warning",
                "routes": {"Maintenance": ["maint.lead@plant.example"], "Quality": ["qa@plant.example", "QA@plant.example"]}}
        body.update(overrides)
        return self.client.put(f"{API}/email/config", json=body, headers=auth("admin"))

    def notify(self, recipient="Maintenance", severity="critical", key="k1"):
        with self.hub.db.session() as session:
            bus.notify(session, [recipient], "VMC-03 down", "Spindle overload stop", source="AG-06", dedupe_key=key,
                       severity=severity, priority="P1", ref_type="machine", ref_id="VMC-03")


class EmailTests(EmailCase):
    def test_config_never_returns_the_password_and_lists_env_variables(self):
        data = self.client.get(f"{API}/email/config", headers=auth("admin")).json()
        self.assertTrue(data["smtp"]["configured"])
        self.assertTrue(data["smtp"]["password_set"])
        self.assertNotIn("s3cret-app-pass", str(data))
        self.assertIn("HUB_SMTP_PASSWORD", [e["name"] for e in data["environment"]])

    def test_department_notification_is_emailed_to_its_routed_addresses(self):
        saved = self.route().json()
        self.assertEqual(saved["routes"]["Quality"], ["qa@plant.example"])            # de-duplicated, case-insensitive
        self.notify()
        with self.hub.db.session() as session:
            rows = session.query(EmailOutbox).all()
            self.assertEqual([r.to_address for r in rows], ["maint.lead@plant.example"])
            self.assertIn("email queued", session.query(Notification).one().delivery_status)
        result = mailer.dispatch(self.hub)
        self.assertEqual(result["sent"], 1)
        message = FakeSMTP.sent[0]
        self.assertEqual(message["To"], "maint.lead@plant.example")
        self.assertIn("[Hub CRITICAL P1] VMC-03 down", message["Subject"])
        self.assertIn("never start or stop machines", message.get_content())
        with self.hub.db.session() as session:
            self.assertEqual(session.query(EmailOutbox).one().status, "Sent")
        self.assertEqual(mailer.dispatch(self.hub)["sent"], 0)                         # never sent twice

    def test_severity_floor_disabled_switch_and_unrouted_departments(self):
        self.route()
        self.notify(severity="info", key="low")                                      # below the warning floor
        self.notify(recipient="Sales", key="sales")                                   # no addresses for Sales
        self.route(enabled=False)
        self.notify(key="off")                                                        # email switched off
        self.assertEqual(self.count(EmailOutbox), 0)
        self.assertEqual(self.count(Notification), 3)                                 # in-app delivery unaffected

    def test_failures_retry_with_backoff_then_fail_and_are_audited(self):
        self.route()
        self.notify()
        FakeSMTP.fail_with = ConnectionRefusedError("connection refused by s3cret-app-pass")
        self.assertEqual(mailer.dispatch(self.hub)["retrying"], 1)
        with self.hub.db.session() as session:
            row = session.query(EmailOutbox).one()
            self.assertEqual((row.status, row.attempts), ("Pending", 1))
            self.assertNotIn("s3cret-app-pass", row.last_error)                       # secret masked in errors
            self.assertGreater(row.next_attempt_at, row.created_at)
        for _ in range(mailer.MAX_ATTEMPTS):
            with self.hub.db.session() as session:
                session.query(EmailOutbox).update({"next_attempt_at": mailer.utcnow()})
            mailer.dispatch(self.hub)
        with self.hub.db.session() as session:
            self.assertEqual(session.query(EmailOutbox).one().status, "Failed")
            self.assertEqual(session.query(AuditLog).filter_by(action="email.failed").count(), 1)
        FakeSMTP.fail_with = None
        retried = self.client.post(f"{API}/email/outbox/1/retry", headers=auth("admin")).json()
        self.assertEqual(retried["status"], "Sent")

    def test_test_email_is_sent_immediately_and_audited(self):
        result = self.client.post(f"{API}/email/test", json={"to": "me@plant.example"}, headers=auth("admin")).json()
        self.assertEqual(result["status"], "Sent")
        self.assertEqual(FakeSMTP.sent[0]["To"], "me@plant.example")
        with self.hub.db.session() as session:
            self.assertEqual(session.query(AuditLog).filter_by(action="email.test").count(), 1)

    def test_guardrails_on_addresses_and_switching_on(self):
        outside = self.route(routes={"Sales": ["buyer@customer.example"]})            # customers are never emailed
        self.assertEqual(outside.status_code, 422)
        self.assertIn("allowed domains", outside.json()["detail"])
        self.assertEqual(self.route(routes={"Quality": ["not-an-address"]}).status_code, 422)
        self.assertEqual(self.route(routes={"Customers": ["a@plant.example"]}).status_code, 422)
        self.hub.smtp = SmtpSettings()
        self.assertEqual(self.route().status_code, 422)                               # cannot switch on without SMTP
        self.assertEqual(self.client.post(f"{API}/email/test", json={"to": "me@plant.example"}, headers=auth("admin")).status_code, 422)
        self.assertEqual(mailer.dispatch(self.hub)["skipped"], "SMTP not configured")

    def test_only_administrators_change_email_settings_and_changes_are_audited(self):
        self.assertEqual(self.client.get(f"{API}/email/config", headers=auth("q.engineer")).status_code, 403)
        body = {"enabled": True, "min_severity": "warning", "routes": {}}
        self.assertEqual(self.client.put(f"{API}/email/config", json=body, headers=auth("q.engineer")).status_code, 403)
        self.route()
        with self.hub.db.session() as session:
            self.assertEqual(session.query(AuditLog).filter_by(action="email.config").count(), 1)
