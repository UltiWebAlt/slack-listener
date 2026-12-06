import sqlite3
import tempfile
import unittest
from pathlib import Path

from bridge.collab import Collaboration
from bridge.events import Incoming
from bridge.history import CHECKPOINT_FLOOR, HistoryPoller, WebApiHistory, format_slack_ts, parse_slack_ts
from bridge.state import State
from tests.test_web_api_history import SignatureStrictClient


class TimestampTests(unittest.TestCase):
    def test_parse_and_format_roundtrip(self):
        self.assertEqual(parse_slack_ts("1796589471.922339"), 1796589471922339)
        self.assertEqual(format_slack_ts(1796589471922339), "1796589471.922339")

    def test_rejects_missing_fraction(self):
        with self.assertRaises(ValueError):
            parse_slack_ts("1796589471")

    def test_format_pads_fraction(self):
        self.assertEqual(format_slack_ts(1796589471000100), "1796589471.000100")

    def test_checkpoint_floor_is_never_zero(self):
        self.assertEqual(CHECKPOINT_FLOOR, "0.000001")
        self.assertNotEqual(CHECKPOINT_FLOOR, "0.000000")


class PollerStringCheckpointTests(unittest.TestCase):
    def test_oldest_passed_as_exact_string(self):
        client = SignatureStrictClient([{"messages": [], "response_metadata": {}}])
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        poller.poll("C1", roots=(), checkpoint="1796589471.922339")
        self.assertEqual(client.calls[0]["params"]["oldest"], "1796589471.922339")

    def test_no_checkpoint_falls_back_to_floor_not_zero(self):
        client = SignatureStrictClient([{"messages": [], "response_metadata": {}}])
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        poller.poll("C1", roots=(), checkpoint=None)
        self.assertEqual(client.calls[0]["params"].get("oldest"), "0.000001")

    def test_advanced_checkpoint_is_decimal_string(self):
        client = SignatureStrictClient(
            [{"messages": [{"ts": "1796589800.123456"}], "response_metadata": {"next_cursor": ""}}]
        )
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        found, advanced = poller.poll("C1", roots=(), checkpoint="1796589471.922339")
        self.assertEqual([m.ts for m in found], ["1796589800.123456"])
        self.assertEqual(advanced, "1796589800.123456")

    def test_advanced_never_regresses(self):
        client = SignatureStrictClient([{"messages": [], "response_metadata": {}}])
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        _, advanced = poller.poll("C1", roots=(), checkpoint="1796589471.922339")
        self.assertEqual(advanced, "1796589471.922339")


def _start_event(ts="1796589471.922339"):
    return Incoming(f"T:C:{ts}", ts, "<@UBRIDGE> collab start lens diagnostics: why errors", "owner", "wake", False)


class SessionInitCheckpointTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")

    def collab(self):
        c = Collaboration(self.path, enabled=True)
        self.addCleanup(c.close)
        return c

    def test_fresh_db_has_no_checkpoint(self):
        self.assertIsNone(self.collab().checkpoint())

    def test_start_persists_exact_init_ts_and_seeds_checkpoint(self):
        ts = "1796589471.922339"
        request = self.collab().start(_start_event(ts))
        self.assertIsNotNone(request)
        conn = sqlite3.connect(self.path)
        row = conn.execute("SELECT init_ts FROM collab_sessions WHERE session = ?", (request.session,)).fetchone()
        conn.close()
        self.assertEqual(row[0], ts)
        self.assertEqual(self.collab().checkpoint(), ts)

    def test_init_ts_is_exact_string_not_float(self):
        ts = "1796589471.100000"
        request = self.collab().start(_start_event(ts))
        conn = sqlite3.connect(self.path)
        stored = conn.execute("SELECT init_ts FROM collab_sessions WHERE session = ?", (request.session,)).fetchone()[0]
        conn.close()
        self.assertIsInstance(stored, str)
        self.assertEqual(stored, "1796589471.100000")

    def test_recover_existing_session_without_checkpoint(self):
        self.collab().start(_start_event("1796589000.500000"))
        conn = sqlite3.connect(self.path)
        conn.execute("DELETE FROM collab_meta WHERE key = 'checkpoint'")
        conn.commit()
        conn.close()
        self.assertEqual(self.collab().checkpoint(), "1796589000.500000")

    def test_checkpoint_persists_across_restart(self):
        self.collab().start(_start_event("1796589471.922339"))
        self.collab().record_checkpoint("1796589800.000001")
        self.assertEqual(self.collab().checkpoint(), "1796589800.000001")

    def test_checkpoint_never_moves_backwards(self):
        c = self.collab()
        c.start(_start_event("1796589471.922339"))
        c.record_checkpoint("1796589800.000001")
        c.record_checkpoint("1796589000.000000")
        self.assertEqual(c.checkpoint(), "1796589800.000001")


if __name__ == "__main__":
    unittest.main()
