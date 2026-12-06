import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.events import Incoming
from bridge.history import SlackMessage
from bridge.state import State
from tests.test_collab import chatgpt, owner


class DrainAckTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")

    def collab(self):
        collab = self.state.collaboration(enabled=True)
        self.addCleanup(collab.close)
        return collab

    def start(self):
        request = self.collab().start(owner())
        self.assertIsNotNone(request)
        return request

    def collab_staged(self):
        with self.state._transaction() as db:
            return [
                tuple(row) for row in db.execute("SELECT key, channel, thread_ts, text FROM collab_delivery ORDER BY rowid")
            ]

    def monitor_keys(self):
        with self.state._transaction() as db:
            return [row[0] for row in db.execute("SELECT event_key FROM collab_monitor ORDER BY rowid")]

    def terminate(self, ts="50.000001"):
        event = Incoming(f"T:C:{ts}", ts, "<@UBRIDGE> collab terminate", "owner", "wake", False, "event")
        self.assertTrue(self.collab().terminate(event))

    def test_peek_does_not_delete_until_staged(self):
        self.start()
        self.terminate()
        deliveries = self.collab().peek()
        self.assertEqual(len(deliveries), 1)
        self.assertEqual(len(self.collab().peek()), 1)
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in deliveries],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in deliveries),
        )
        self.assertEqual(self.collab().peek(), [])
        self.assertEqual(len(self.collab_staged()), 1)

    def test_crash_before_staging_keeps_rows(self):
        self.start()
        self.terminate()
        self.collab().peek()
        self.assertEqual(len(self.monitor_keys()), 1)
        self.assertEqual(self.collab_staged(), [])
        again = self.collab().peek()
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in again],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in again),
        )
        self.assertEqual(len(self.collab_staged()), 1)
        self.assertEqual(self.monitor_keys(), [])

    def test_replayed_page_does_not_duplicate_delivery(self):
        self.start()
        page = (SlackMessage("C1", "50.000100", "50.000001", "<@UBRIDGE> lens: more", "ACHATGPT", "UOWNER", None, None),)
        collab = self.collab()
        collab.filter(page)
        collab.receive(chatgpt(ts="50.000100", text="<@UBRIDGE> lens is healthy"))
        first = collab.peek()
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in first],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in first),
        )
        staged_first = list(self.collab_staged())
        collab.filter(page)
        collab.receive(chatgpt(ts="50.000100", text="<@UBRIDGE> lens is healthy"))
        second = collab.peek()
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in second],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in second),
        )
        self.assertEqual(self.collab_staged(), staged_first)

    def test_terminal_envelope_still_consumes_pending(self):
        self.start()
        self.terminate()
        collab = self.collab()
        deliveries = collab.peek()
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in deliveries],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in deliveries),
        )
        with self.state._transaction() as db:
            pending = db.execute("SELECT COUNT(*) FROM collab_pending").fetchone()[0]
        self.assertEqual(pending, 0)


if __name__ == "__main__":
    unittest.main()
