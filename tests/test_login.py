"""Static sign-in: pick a role, type the fixed password, get the user's token; wrong passwords are audited and locked."""
import os
from unittest import mock

from routes import auth as auth_api
from services.models import AuditLog

from test_hub import API
from test_manual_entry import ManualCase


class LoginTests(ManualCase):
    def setUp(self):
        super().setUp()
        auth_api._failures.clear()

    def login(self, username, password):
        return self.client.post(f"{API}/login", json={"username": username, "password": password})

    def test_roles_list_has_no_secrets(self):
        data = self.client.get(f"{API}/login/roles").json()
        self.assertTrue(data["enabled"])
        roles = {u["role"] for u in data["users"]}
        self.assertTrue({"administrator", "maintenance_supervisor", "operator", "sales"} <= roles)
        self.assertFalse(any("token" in u or "password" in u for u in data["users"]))

    def test_correct_password_returns_token_that_works(self):
        response = self.login("m.supervisor", "m.supervisor@123")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["role"], "maintenance_supervisor")
        me = self.client.get(f"{API}/me", headers={"Authorization": f"Bearer {body['token']}"}).json()
        self.assertEqual(me["username"], "m.supervisor")
        self.assertEqual(self.count(AuditLog, AuditLog.action == "auth.login", AuditLog.allowed.is_(True)), 1)

    def test_wrong_password_is_refused_audited_and_locked(self):
        for _ in range(5):
            self.assertEqual(self.login("admin", "guess").status_code, 401)
        self.assertEqual(self.login("admin", "admin@123").status_code, 429)          # locked even with the right one
        self.assertEqual(self.login("nobody", "nobody@123").status_code, 401)
        self.assertEqual(self.count(AuditLog, AuditLog.action == "auth.login", AuditLog.allowed.is_(False)), 6)

    def test_configured_passwords_replace_the_default(self):
        with mock.patch.dict(os.environ, {"HUB_STATIC_PASSWORDS": "operator:Shift-A-2026"}):
            self.assertEqual(self.login("operator", "operator@123").status_code, 401)
            self.assertEqual(self.login("operator", "Shift-A-2026").status_code, 200)
            self.assertIsNone(self.client.get(f"{API}/login/roles").json()["password_hint"])
