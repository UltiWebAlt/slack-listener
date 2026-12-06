import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.config import BridgeConfig
from bridge.events import Incoming
from bridge.service import Bridge
from bridge.state import State

CFG = BridgeConfig(
    workspace_id="TTEST",
    channel_id="C1",
    owner_user_id="UOWNER",
    chatgpt_app_id="ACHATGPT",
    chatgpt_user_id="UCHATGPT",
    session_id="ses_test",
    service_file=Path("/nonexistent/service.json"),
    state_path=Path(".bridge/state.db"),
    control_socket=Path(".bridge/control.sock"),
    max_bot_turns=2,
    collab_enabled=True,
)

FINDINGS = "lens: found it. the routing confidence dropped to 0.4"


def owner(ts="1796589471.922339"):
    return Incoming(f"T:C:{ts}", ts, "<@UBRIDGE> lens diagnostics: why errors", "owner", "wake", False, "event")


class FakeClient:
    def __init__(self, reply=FINDINGS):
        self.reply = reply
        self.runs = []
        self.error = None

    def queue(self, text, operation_id, metadata):
        pass

    def run(self, text, operation_id, metadata):
        if self.error is not None:
            raise self.error
        self.runs.append((text, operation_id))
        return self.reply


class FakePost:
    def __init__(self):
        self.calls = []

    def __call__(self, channel, thread_ts, text):
        self.calls.append((channel, thread_ts, text))


class PendingLifecycleTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")
        self.client = FakeClient()
        self.post = FakePost()

    def bridge(self):
        return Bridge(
            state=self.state,
            client=self.client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=self.post,
        )

    def start(self):
        with self.state.collaboration(enabled=True) as collab:
            request = collab.start(owner())
        self.assertIsNotNone(request)
        return request

    def pending_rows(self):
        conn = sqlite3.connect(self.path)
        self.addCleanup(conn.close)
        return conn.execute("SELECT session, state, question FROM collab_pending ORDER BY session").fetchall()

    def test_created_request_is_queued(self):
        self.start()
        self.assertEqual(self.pending_rows(), [(1, "queued", "")])

    def test_claim_marks_running_and_cannot_be_claimed_twice(self):
        self.start()
        self.assertIsNotNone(self.state.claim_pending(1))
        self.assertIsNone(self.state.claim_pending(1))
        self.assertEqual(self.pending_rows(), [(1, "running", "")])

    def test_answered_request_is_deleted_after_durable_reply(self):
        self.start()
        self.bridge()._answer_pending()
        self.assertEqual(self.pending_rows(), [])
        self.assertEqual(len(self.client.runs), 1)
        with self.state._transaction() as db:
            answered = db.execute(
                "SELECT correlation_id FROM collab_requests WHERE session = 1 AND state = 'answered'"
            ).fetchone()
        self.assertIsNotNone(answered)

    def test_empty_reply_is_retained_as_failed_and_not_retried(self):
        self.start()
        self.client.reply = None
        bridge = self.bridge()
        bridge._answer_pending()
        bridge._answer_pending()
        self.assertEqual(self.pending_rows(), [(1, "failed", "empty reply")])
        self.assertEqual(len(self.client.runs), 1)

    def test_execution_failure_is_retained_as_failed_and_not_retried(self):
        self.start()
        self.client.error = RuntimeError("opencode died")
        bridge = self.bridge()
        bridge._answer_pending()
        bridge._answer_pending()
        self.assertEqual(self.pending_rows(), [(1, "failed", "run failed")])
        self.assertEqual(len(self.client.runs), 0)

    def test_pending_is_recovered_after_restart_while_queued(self):
        self.start()
        restarted = State(self.path, 10, channel_id="C1")
        bridge = Bridge(
            state=restarted,
            client=self.client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=self.post,
        )
        bridge._answer_pending()
        self.assertEqual(self.pending_rows(), [])
        self.assertEqual(len(self.client.runs), 1)

    def test_running_rows_are_not_rerun_after_crash(self):
        self.start()
        self.state.claim_pending(1)
        self.bridge()._answer_pending()
        self.assertEqual(self.client.runs, [])
        self.assertEqual(self.pending_rows(), [(1, "running", "")])

    def test_preexisting_rows_are_marked_failed_on_migration(self):
        self.start()
        conn = sqlite3.connect(self.path)
        conn.execute("ALTER TABLE collab_pending DROP COLUMN state")
        conn.commit()
        conn.close()
        State(self.path, 10, channel_id="C1")
        self.assertEqual(self.pending_rows(), [(1, "failed", "migrated after restart")])
        self.bridge()._answer_pending()
        self.assertEqual(self.client.runs, [])


if __name__ == "__main__":
    unittest.main()
