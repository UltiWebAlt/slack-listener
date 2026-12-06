import unittest

from bridge.history import CHECKPOINT_FLOOR, HistoryPoller, WebApiHistory, format_slack_ts, parse_slack_ts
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


if __name__ == "__main__":
    unittest.main()
