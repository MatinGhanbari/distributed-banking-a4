import unittest

from app.events import InvalidEvent, fingerprint, validate_event


class EventTests(unittest.TestCase):
    def setUp(self):
        self.event = {
            "schema_version": 1,
            "event_id": "298130ef-2a83-47ea-89c4-5e13db0261c1",
            "account_id": "حساب-1",
            "type": "deposit",
            "amount": 125,
            "occurred_at": "2026-12-22T12:00:00Z",
        }

    def test_valid_and_stable_fingerprint(self):
        event = validate_event(self.event, "حساب-1".encode())
        self.assertEqual(fingerprint(event), fingerprint(dict(reversed(list(event.items())))))
        self.assertNotEqual(fingerprint(event), fingerprint({**event, "amount": 126}))

    def test_rejects_bad_inputs(self):
        for field, value in [("amount", 0), ("amount", True), ("type", "transfer"),
                             ("occurred_at", "2026-01-01"), ("event_id", "bad")]:
            with self.subTest(field=field, value=value), self.assertRaises(InvalidEvent):
                validate_event({**self.event, field: value}, "حساب-1".encode())
        with self.assertRaises(InvalidEvent):
            validate_event(self.event, b"other")

    def test_bad_account_text_is_invalid(self):
        for account in ("bad\0id", "\ud800"):
            with self.subTest(account=ascii(account)), self.assertRaises(InvalidEvent):
                validate_event({**self.event, "account_id": account}, b"bad")

    def test_timestamp_is_canonical_and_utf8_safe(self):
        value = {**self.event, "occurred_at": "2026-12-22\ud80012:00:00Z"}
        event = validate_event(value, "حساب-1".encode())
        self.assertEqual(event["occurred_at"], "2026-12-22T12:00:00+00:00")
        fingerprint(event)


if __name__ == "__main__":
    unittest.main()
