"""Emails show the agents' plain names (Maintenance Agent, Quality Agent), never the internal codes."""
import unittest
from datetime import datetime
from types import SimpleNamespace

from services.mailer import compose


class EmailNames(unittest.TestCase):
    def test_codes_replaced_in_subject_and_body(self):
        note = SimpleNamespace(severity="warning", priority=None, is_simulated=False, title="AG-07 spike on X2-060",
                               body="AG-06 checks it against the thresholds", source_agent="AG-06", recipient="Maintenance",
                               ref_type=None, ref_id=None, created_at=datetime(2026, 12, 6, 10, 0))
        subject, body = compose(note)
        self.assertEqual(subject, "[Hub WARNING] Quality Agent spike on X2-060")
        self.assertIn("Maintenance Agent checks it against the thresholds", body)
        self.assertIn("Raised by agent: Maintenance Agent", body)
        self.assertNotIn("AG-0", subject + body)


if __name__ == "__main__":
    unittest.main()
