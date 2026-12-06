import unittest

from bridge.history import HistoryPage, HistoryPoller, SlackApiError, SlackMessage, parse_slack_ts


def message(ts, *, thread_ts=None, text="hello", app_id="ACHATGPT", user="UOWNER"):
    return SlackMessage("C1", ts, thread_ts, text, app_id, user, None, None)


class FakeHistory:
    def __init__(self, channel=None, threads=None, failures=None):
        self.channel = channel or {}
        self.threads = threads or {}
        self.failures = list(failures or [])
        self.calls = []

    def _respond(self, pages, oldest, cursor, call):
        self.calls.append(call)
        if self.failures:
            failure = self.failures.pop(0)
            if failure is not None:
                raise failure
        index = int(cursor or 0)
        next_cursor = str(index + 1) if index + 1 < len(pages) else None
        selected = tuple(
            item for item in pages[index] if oldest is None or parse_slack_ts(item.ts) > parse_slack_ts(oldest)
        )
        return HistoryPage(selected, next_cursor is not None, next_cursor)

    def history(self, channel, *, oldest, cursor):
        return self._respond(self.channel.get(channel, [[]]), oldest, cursor, ("history", oldest, cursor))

    def replies(self, channel, ts, *, oldest, cursor):
        return self._respond(self.threads.get(ts, [[]]), oldest, cursor, ("replies", ts, oldest, cursor))


class PollerTests(unittest.TestCase):
    def setUp(self):
        self.sleeps = []
        self.history = FakeHistory()
        self.poller = HistoryPoller(self.history, sleep=self.sleeps.append)

    def test_channel_history_follows_cursors(self):
        self.history.channel["C1"] = [[message("100.1"), message("100.2")], [message("100.3")]]
        found, checkpoint = self.poller.poll("C1", roots=(), checkpoint="99.000000")
        self.assertEqual([m.ts for m in found], ["100.1", "100.2", "100.3"])
        self.assertEqual(checkpoint, "100.300000")
        self.assertEqual(self.history.calls[0][2], None)
        self.assertEqual(self.history.calls[1][2], "1")

    def test_thread_replies_follow_cursors(self):
        self.history.threads["90.5"] = [[message("90.5", thread_ts="90.5")], [message("91.1", thread_ts="90.5")]]
        found, _ = self.poller.poll("C1", roots=("90.5",), checkpoint="90.000000")
        self.assertEqual([m.ts for m in found], ["90.5", "91.1"])

    def test_messages_older_than_checkpoint_are_dropped(self):
        self.history.channel["C1"] = [[message("100.1"), message("100.2")]]
        found, checkpoint = self.poller.poll("C1", roots=(), checkpoint="100.150000")
        self.assertEqual([m.ts for m in found], ["100.2"])
        self.assertEqual(checkpoint, "100.200000")

    def test_empty_poll_keeps_checkpoint(self):
        found, checkpoint = self.poller.poll("C1", roots=(), checkpoint="100.500000")
        self.assertEqual(found, ())
        self.assertEqual(checkpoint, "100.500000")

    def test_rate_limit_honours_retry_after(self):
        self.history.failures = [SlackApiError("429", retry_after=7, transient=True)]
        self.history.channel["C1"] = [[message("100.1")]]
        found, _ = self.poller.poll("C1", roots=(), checkpoint="0.000001")
        self.assertEqual([m.ts for m in found], ["100.1"])
        self.assertEqual(self.sleeps, [7])

    def test_transient_failures_back_off(self):
        self.history.failures = [SlackApiError("io", transient=True), SlackApiError("io", transient=True)]
        self.history.channel["C1"] = [[message("100.1")]]
        self.poller.poll("C1", roots=(), checkpoint="0.000001")
        self.assertEqual(self.sleeps, [1.0, 2.0])

    def test_non_transient_failure_propagates(self):
        self.history.failures = [SlackApiError("invalid_auth")]
        with self.assertRaises(SlackApiError):
            self.poller.poll("C1", roots=(), checkpoint="0.000001")
        self.assertEqual(self.sleeps, [])

    def test_pagination_is_bounded(self):
        self.history.channel["C1"] = [[message(f"100.0{n}")] for n in range(30)]
        poller = HistoryPoller(self.history, max_pages=3, sleep=self.sleeps.append)
        poller.poll("C1", roots=(), checkpoint="0.000001")
        self.assertEqual([call[0] for call in self.history.calls].count("history"), 3)
