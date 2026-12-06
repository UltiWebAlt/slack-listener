import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.collab_commands import parse_response, parse_start, response_text
from bridge.events import Incoming
from bridge.state import State


class CommandParsingTests(unittest.TestCase):
    def test_start_requires_a_diagnostic_word(self):
        self.assertIsNone(parse_start("<@UBRIDGE> please help"))
        self.assertIsNotNone(parse_start("<@UBRIDGE> collab start lens diagnostics"))

    def test_start_records_scope_owners_and_budget(self):
        start = parse_start("<@UBRIDGE> <@UOWNER> collab start switchyard diagnostics, except litellm, Three exchanges")
        self.assertEqual(start.scope, ("switchyard",))
        self.assertEqual(start.excluded, ("litellm",))
        self.assertEqual(start.owners, ("UBRIDGE", "UOWNER"))
        self.assertEqual(start.exchanges, 3)
        self.assertEqual(start.minutes, 5)

    def test_start_caps_exchange_request(self):
        self.assertEqual(parse_start("<@UBRIDGE> collab start lens diagnostics, 99 exchanges").exchanges, 5)

    def test_response_terminate_is_recognised(self):
        self.assertEqual(parse_response(response_text(1, "1" * 16, "terminate", "")).intent, "terminate")

    def test_plain_answer_is_rejected(self):
        self.assertIsNone(parse_response("<@UBRIDGE> lens errors are gone"))


class PendingDeliveryTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C0APGJFHEA1")

    def start(self):
        return self.state.collaboration(enabled=True).start(
            Incoming(
                "event-1.000001", "1.000001", "<@UBRIDGE> collab start lens diagnostics", "owner", "wake", False, "event"
            )
        )

    def test_mark_pending_then_answer_records_an_exchange(self):
        start = self.start()
        self.state.mark_pending(1, start.correlation_id, "prompt text", "1.000002", "question text")
        pending = self.state.pending_sessions()
        self.assertEqual(
            pending,
            [
                (
                    1,
                    {
                        "correlation": start.correlation_id,
                        "prompt": "prompt text",
                        "reply_ts": "1.000002",
                        "question": "question text",
                    },
                )
            ],
        )
        self.assertIsNotNone(self.state.claim_pending(1))
        answered = self.state.answer_pending(1, "<@UBRIDGE> lens is healthy")
        self.assertEqual(answered, (1, "question text"))
        self.assertEqual(self.state.pending_sessions(), [])
        with self.state._transaction() as db:
            count = db.execute(
                "SELECT COUNT(*) FROM collab_requests WHERE session = 1 AND state = 'outstanding'"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_answer_pending_without_a_record_is_none(self):
        self.assertIsNone(self.state.answer_pending(99, "reply"))

    def test_stage_outbox_and_post_round_trip(self):
        self.state.stage_deliveries(
            [("envelope:1:abc", "text-a", {"session": 1}), ("terminal:1", "text-b", {"session": 1})],
            fallback_thread="1.000001",
        )
        queued = self.state.outbox()
        self.assertEqual([row[0] for row in queued], ["envelope:1:abc", "terminal:1"])
        self.assertTrue(all(row[1] == "C0APGJFHEA1" and row[2] == "1.000001" for row in queued))
        self.state.posted("envelope:1:abc")
        self.assertEqual([row[0] for row in self.state.outbox()], ["terminal:1"])

    def test_stage_deliveries_is_idempotent(self):
        self.state.stage_deliveries([("envelope:1:abc", "text", {"session": 1})], fallback_thread="1.000001")
        self.state.stage_deliveries([("envelope:1:abc", "text", {"session": 1})], fallback_thread="1.000001")
        self.assertEqual(len(self.state.outbox()), 1)


if __name__ == "__main__":
    unittest.main()
