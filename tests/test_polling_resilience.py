import threading
import unittest
from dataclasses import replace

from bridge.collab_commands import response_text
from bridge.history import SlackApiError
from bridge.service import Bridge
from tests.test_pending_lifecycle import FakeExecutor
from tests.test_service import CFG, SELF_BOT, SELF_USER, FakeClient, FakePost

POLLED_TS = "1796577802.730489"


class MonitorTarget:
    def __init__(self, roots):
        self.roots = roots


class PollFedCollaboration:
    def __init__(self, checkpoint):
        self._checkpoint = checkpoint
        self.recorded = None
        self.filtered = []

    def acquisition_floor(self, checkpoint: str | None) -> str | None:
        return checkpoint

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def expire(self):
        pass

    def monitor_target(self):
        return MonitorTarget(("1796577773.964419",))

    def checkpoint(self):
        return self._checkpoint

    def record_checkpoint(self, advanced):
        self.recorded = advanced

    def filter(self, messages):
        self.filtered.extend(messages)
        return messages

    def receive(self, event):
        from types import SimpleNamespace

        return SimpleNamespace(kind="ignore")

    def drain(self):
        return []


class PollFedState:
    def __init__(self, checkpoint):
        self.collab = PollFedCollaboration(checkpoint)
        self.staged = []

    def bind(self, workspace_id, channel_id, session_id):
        pass

    def pending_sessions(self):
        return ()

    def outbox(self, *, fixture_only=False):
        return ()

    def next_due_root(self):
        return None

    def last_stop(self):
        return None

    def collaboration(self, *, enabled=True, fixture_only=False):
        return self.collab

    def monitor_claimed(self, ts):
        return True

    def monitor_record(self, advanced, messages):
        pass

    def stage_deliveries(self, deliveries, fallback_thread=None):
        self.staged.extend(deliveries)


class RecoveringPoller:
    def __init__(self, failures, messages):
        self.failures = list(failures)
        self.messages = tuple(messages)
        self.calls = 0
        self.asked_for = []

    def poll(self, channel, *, roots, checkpoint):
        self.calls += 1
        self.asked_for.append((channel, roots, checkpoint))
        if self.failures:
            raise self.failures.pop(0)
        return self.messages, "1796577802.730489"


class PollingResilienceTests(unittest.TestCase):
    def build(self, poller, *, state):
        config = replace(CFG, polling_interval_seconds=1, collab_enabled=True)
        return Bridge(
            state=state,
            client=FakeClient(),
            config=config,
            self_user_id=SELF_USER,
            self_bot_id=SELF_BOT,
            post_reply=FakePost(),
            poller=poller,
            collaboration_executor=FakeExecutor(FakeClient()),
        )

    def test_recoverable_poll_exception_does_not_kill_worker(self):
        poller = RecoveringPoller([SlackApiError("history", transient=True)], [])
        state = PollFedState(checkpoint="100.000001")
        bridge = self.build(poller, state=state)
        with self.assertLogs("bridge.service", level="WARNING") as logs:
            bridge.start()
            bridge._wake()
            for _ in range(400):
                if poller.calls >= 2:
                    break
                threading.Event().wait(0.01)
            worker = bridge._worker
            alive = worker.is_alive()
            bridge.stop()
        self.assertTrue(alive, "worker thread died after a recoverable poll failure")
        self.assertGreaterEqual(poller.calls, 2)
        self.assertTrue(any("bridge cycle failed" in line for line in logs.output))

    def test_polling_recovers_after_transient_failure(self):
        from bridge.history import SlackMessage

        message = SlackMessage(
            "CTEST",
            POLLED_TS,
            None,
            response_text(1, "0123456789abcdef", "answer", "lens: found it"),
            "ACHATGPT",
            "UCHATGPT",
            None,
            None,
        )
        poller = RecoveringPoller([SlackApiError("history", transient=True)], [message])
        state = PollFedState(checkpoint="100.000001")
        bridge = self.build(poller, state=state)

        with self.assertRaises(SlackApiError):
            bridge._cycle()

        self.assertEqual(poller.calls, 1)
        self.assertEqual(state.collab.filtered, [])

        bridge._cycle()

        self.assertEqual(poller.calls, 2)
        self.assertEqual([m.ts for m in state.collab.filtered], [POLLED_TS])
        self.assertEqual(state.collab.recorded, "1796577802.730489")
        self.assertEqual(poller.asked_for[1][0], CFG.channel_id)
        self.assertEqual(poller.asked_for[1][2], "100.000001")

    def test_non_recoverable_failure_is_contained_and_worker_survives(self):
        poller = RecoveringPoller([SlackApiError("invalid_auth", transient=False)], [])
        state = PollFedState(checkpoint="100.000001")
        bridge = self.build(poller, state=state)
        with self.assertLogs("bridge.service", level="WARNING"):
            bridge.start()
            bridge._wake()
            for _ in range(400):
                if poller.calls >= 2:
                    break
                threading.Event().wait(0.01)
            worker = bridge._worker
            alive = worker.is_alive()
            bridge.stop()
        self.assertTrue(alive)
        self.assertGreaterEqual(poller.calls, 2)


if __name__ == "__main__":
    unittest.main()
