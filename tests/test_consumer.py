import json
import os
import unittest
from unittest.mock import MagicMock, patch

os.environ["CONSUMER_GROUP"] = "analytics"
from app import consumer
from app.fixture import make_event


class Message:
    def __init__(self, value, key=b"run-account-0"):
        self.payload, self.record_key = value, key
    def value(self): return self.payload
    def key(self): return self.record_key
    def topic(self): return "banking-events"
    def partition(self): return 1
    def offset(self): return 7


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.event = make_event("run", 0)
        self.message = Message(json.dumps(self.event).encode())
        self.client = MagicMock()
        self.client.commit.return_value = [MagicMock(error=None)]

    def test_database_completes_before_offset_commit(self):
        actions = []
        with patch.object(consumer.psycopg, "connect") as connect, \
             patch.object(consumer, "apply_event", side_effect=lambda *a: actions.append("db") or "processed"):
            connect.return_value.__enter__.return_value = MagicMock()
            self.client.commit.side_effect = lambda **kw: actions.append("commit") or [MagicMock(error=None)]
            consumer.process(self.message, self.client, MagicMock())
        self.assertEqual(actions, ["db", "commit"])

    def test_invalid_is_acked_to_dlq_before_commit(self):
        actions = []
        with patch.object(consumer, "send_confirmed", side_effect=lambda *a: actions.append("dlq")):
            self.client.commit.side_effect = lambda **kw: actions.append("commit") or [MagicMock(error=None)]
            consumer.process(Message(b"not json"), self.client, MagicMock())
        self.assertEqual(actions, ["dlq", "commit"])

    def test_nested_json_is_dead_lettered(self):
        with patch.object(consumer, "send_confirmed") as sent:
            consumer.process(Message(("[" * 3000 + "]" * 3000).encode()), self.client, MagicMock())
        self.assertTrue(sent.called)
        self.client.commit.assert_called_once()

    def test_unresolved_dlq_or_database_failure_never_commits(self):
        with patch.object(consumer, "send_confirmed", side_effect=RuntimeError("down")), \
             patch.object(consumer.time, "sleep"):
            with self.assertRaises(RuntimeError):
                consumer.process(Message(b"bad"), self.client, MagicMock())
        self.client.commit.assert_not_called()
        with patch.object(consumer.psycopg, "connect", side_effect=RuntimeError("down")), \
             patch.object(consumer.time, "sleep"):
            with self.assertRaises(RuntimeError):
                consumer.process(self.message, self.client, MagicMock())
        self.client.commit.assert_not_called()

    def test_conflicting_duplicate_goes_to_dlq(self):
        with patch.object(consumer.psycopg, "connect"), \
             patch.object(consumer, "apply_event", side_effect=consumer.Conflict("different content")), \
             patch.object(consumer, "send_confirmed") as sent:
            consumer.process(self.message, self.client, MagicMock())
        envelope = sent.call_args.args[3]
        self.assertEqual(envelope["reason"], "different content")
        self.assertEqual(sent.call_args.args[2], b"analytics/banking-events/1/7")
        self.client.commit.assert_called_once()

    def test_commit_failure_propagates(self):
        self.client.commit.return_value = [MagicMock(error="rebalance")]
        with patch.object(consumer, "send_confirmed"):
            with self.assertRaises(RuntimeError):
                consumer.process(Message(b"bad"), self.client, MagicMock())

    def test_existing_identical_event_has_no_second_effect(self):
        conn = MagicMock()
        conn.execute.side_effect = [MagicMock(fetchone=lambda: None),
                                    MagicMock(fetchone=lambda: (consumer.fingerprint(self.event),))]
        self.assertEqual(consumer.apply_event(conn, self.event, self.message), "duplicate")
        self.assertEqual(conn.execute.call_count, 2)

    def test_existing_changed_event_is_a_conflict(self):
        conn = MagicMock()
        conn.execute.side_effect = [MagicMock(fetchone=lambda: None),
                                    MagicMock(fetchone=lambda: ("different",))]
        with self.assertRaises(consumer.Conflict):
            consumer.apply_event(conn, self.event, self.message)
        self.assertEqual(conn.execute.call_count, 2)


if __name__ == "__main__":
    unittest.main()
