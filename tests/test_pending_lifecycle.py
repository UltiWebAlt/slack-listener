import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

from bridge.config import BridgeConfig
from bridge.diagnostic_executor import DiagnosticDenied
from bridge.diagnostic_reads import DiagnosticReadError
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
    return Incoming(
        f"TTEST:C1:{ts}", ts, "<@UBRIDGE> collab start Lens diagnostics: why errors", "owner", "wake", False, "event"
    )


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


class FakeExecutor:
    def __init__(self, client):
        self.client = client
        self.created = []
        self.calls = []

    def create_session(self, collaboration_id):
        self.created.append(collaboration_id)
        return f"ses_collaboration_{collaboration_id}"

    def run(self, session_id, text, operation_id, *, scope, deadline):
        self.calls.append((session_id, text, scope, deadline))
        return self.client.run(text, operation_id, {})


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
        self.executor = FakeExecutor(self.client)

    def bridge(self):
        return Bridge(
            state=self.state,
            client=self.client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=self.post,
            collaboration_executor=self.executor,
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

    def test_executor_result_cannot_rewrite_a_request_closed_during_execution(self):
        request = self.start()
        self.assertIsNotNone(self.state.claim_pending(request.session))
        terminated = Incoming(
            "TTEST:C1:1796589472.000001",
            request.root_ts,
            "<@UBRIDGE> collab terminate",
            "owner",
            "wake",
            False,
            "event",
        )
        with self.state.collaboration(enabled=True) as collab:
            self.assertTrue(collab.terminate(terminated))

        self.assertIsNone(self.state.answer_pending(request.session, "Lens trace ID result, span count 7."))
        with self.state._transaction() as db:
            saved = db.execute(
                "SELECT state, answer_ts FROM collab_requests WHERE session = ? AND correlation_id = ?",
                (request.session, request.correlation_id),
            ).fetchone()
            terminal = db.execute(
                "SELECT correlation_id, outcome FROM collab_terminal WHERE session = ?", (request.session,)
            ).fetchone()
            exchanges = db.execute("SELECT COUNT(*) FROM collab_exchanges WHERE session = ?", (request.session,)).fetchone()[
                0
            ]
        self.assertEqual(tuple(saved), ("closed", None))
        self.assertEqual(tuple(terminal), (None, "terminated by owner"))
        self.assertEqual(exchanges, 0)

    def _successful_diagnostic_waiting_for_followup_expiration(self):
        self.start()
        self.bridge()._answer_pending()
        with self.state._transaction() as db:
            db.execute("UPDATE collab_sessions SET deadline = 0 WHERE session = 1")
            requests = db.execute(
                "SELECT correlation_id, state, answer_ts, diagnostics FROM collab_requests "
                "WHERE session = 1 ORDER BY CASE state WHEN 'answered' THEN 0 ELSE 1 END"
            ).fetchall()
        self.assertEqual([row[1] for row in requests], ["answered", "outstanding"])
        self.assertTrue(requests[0][2])
        self.assertTrue(requests[0][3])
        return requests

    def test_expiration_preserves_successful_diagnostic_and_records_outstanding_correlation(self):
        requests = self._successful_diagnostic_waiting_for_followup_expiration()

        with self.state.collaboration(enabled=True) as collab:
            self.assertEqual(collab.expire(), [1])
            self.assertEqual(collab.terminal(1), "expired")

        with self.state._transaction() as db:
            states = db.execute(
                "SELECT correlation_id, state, answer_ts, diagnostics FROM collab_requests "
                "WHERE session = 1 ORDER BY CASE state WHEN 'answered' THEN 0 ELSE 1 END"
            ).fetchall()
            terminal = db.execute(
                "SELECT correlation_id FROM collab_terminal WHERE session = 1 AND outcome = 'expired'"
            ).fetchone()
        self.assertEqual(states[0][0], requests[0][0])
        self.assertEqual(states[0][1:], tuple(requests[0][1:]))
        self.assertEqual(states[1][0:2], (requests[1][0], "expired"))
        self.assertEqual(terminal[0], requests[1][0])

    def test_duplicate_expiration_is_idempotent(self):
        self._successful_diagnostic_waiting_for_followup_expiration()

        with self.state.collaboration(enabled=True) as collab:
            self.assertEqual(collab.expire(), [1])
            self.assertEqual(collab.expire(), [])

        with self.state._transaction() as db:
            terminals = db.execute("SELECT correlation_id, outcome FROM collab_terminal WHERE session = 1").fetchall()
            states = db.execute(
                "SELECT state FROM collab_requests WHERE session = 1 ORDER BY CASE state WHEN 'answered' THEN 0 ELSE 1 END"
            ).fetchall()
        self.assertEqual(terminals, [(self._last_request_correlation(), "expired")])
        self.assertEqual(states, [("answered",), ("expired",)])

    def test_expiration_rolls_back_atomically(self):
        requests = self._successful_diagnostic_waiting_for_followup_expiration()
        with self.state._transaction() as db:
            db.execute(
                "CREATE TRIGGER reject_expiration BEFORE INSERT ON collab_terminal "
                "BEGIN SELECT RAISE(ABORT, 'expiration write failed'); END"
            )

        with (
            self.state.collaboration(enabled=True) as collab,
            self.assertRaisesRegex(sqlite3.IntegrityError, "expiration write failed"),
        ):
            collab.expire()

        with self.state._transaction() as db:
            session = db.execute("SELECT state FROM collab_sessions WHERE session = 1").fetchone()
            states = db.execute(
                "SELECT correlation_id, state FROM collab_requests WHERE session = 1 "
                "ORDER BY CASE state WHEN 'answered' THEN 0 ELSE 1 END"
            ).fetchall()
            terminals = db.execute("SELECT * FROM collab_terminal WHERE session = 1").fetchall()
            db.execute("DROP TRIGGER reject_expiration")
        self.assertEqual(session[0], "open")
        self.assertEqual(states, [(requests[0][0], "answered"), (requests[1][0], "outstanding")])
        self.assertEqual(terminals, [])

    def _last_request_correlation(self):
        with self.state._transaction() as db:
            return db.execute(
                "SELECT correlation_id FROM collab_requests WHERE session = 1 AND state = 'expired'"
            ).fetchone()[0]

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
            collaboration_executor=self.executor,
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

    def test_distinct_human_collaborations_have_persisted_distinct_sessions(self):
        first = self.start()
        self.bridge()._answer_pending()
        with self.state.collaboration(enabled=True) as collab:
            other = owner("1796589472.000001")
            second = collab.start(other)
        self.bridge()._answer_pending()
        restarted = State(self.path, 10, channel_id="C1")
        self.assertEqual(restarted.execution_session(first.session), "ses_collaboration_1")
        self.assertEqual(restarted.execution_session(second.session), "ses_collaboration_2")
        self.assertEqual(self.executor.created, [first.session, second.session])
        self.assertEqual([call[0] for call in self.executor.calls], ["ses_collaboration_1", "ses_collaboration_2"])
        self.assertEqual([call[1] for call in self.executor.calls], [owner().text, other.text])
        self.assertEqual(self.executor.calls[0][2], ("lens",))

    def test_rejects_executor_reuse_of_pinned_session(self):
        self.start()
        self.executor.create_session = lambda _: CFG.session_id
        self.bridge()._answer_pending()
        self.assertEqual(self.executor.calls, [])
        self.assertIsNone(self.state.execution_session(1))

    def test_rejects_reuse_of_another_collaborations_execution_session(self):
        first = self.start()
        self.bridge()._answer_pending()
        with self.state.collaboration(enabled=True) as collab:
            second = collab.start(owner("1796589472.000001"))
        self.executor.create_session = lambda _: self.state.execution_session(first.session)
        self.bridge()._answer_pending()
        self.assertEqual(len(self.executor.calls), 1)
        self.assertIsNone(self.state.execution_session(second.session))

    def test_executor_error_does_not_log_credentials(self):
        self.start()
        self.client.error = KeyError("private-test-secret")
        with self.assertLogs("bridge.service", level="WARNING") as logs:
            self.bridge()._answer_pending()
        self.assertNotIn("private-test-secret", "\n".join(logs.output))
        self.assertEqual(self.pending_rows(), [(1, "failed", "run failed")])

    def test_diagnostic_read_error_closes_with_one_sanitized_terminal_and_no_retry(self):
        request = self.start()
        self.client.error = DiagnosticReadError("sensitive upstream detail")
        bridge = self.bridge()
        with self.assertLogs("bridge.service", level="WARNING") as logs:
            bridge._answer_pending()
            bridge._answer_pending()
        self.assertNotIn("sensitive upstream detail", "\n".join(logs.output))
        self.assertEqual(len(self.executor.calls), 1)
        self.assertEqual(self.pending_rows(), [])
        self.assertEqual(len(self.post.calls), 1)
        terminal = json.loads(self.post.calls[0][2].splitlines()[1])
        self.assertEqual(terminal["opencode_collab"], "terminate")
        self.assertEqual(terminal["correlation"], request.correlation_id)
        self.assertEqual(terminal["body"], "reason: diagnostic API read failed")
        with self.state._transaction() as db:
            self.assertEqual(db.execute("SELECT state FROM collab_sessions").fetchone()[0], "closed")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM collab_exchanges").fetchone()[0], 0)

    def test_diagnostic_command_denial_is_not_classified_as_api_read_failure(self):
        request = self.start()
        self.client.error = DiagnosticDenied("command is not allowed")
        bridge = self.bridge()
        with self.assertLogs("bridge.service", level="WARNING") as logs:
            bridge._answer_pending()
            bridge._answer_pending()
        self.assertNotIn("command is not allowed", "\n".join(logs.output))
        self.assertEqual(len(self.executor.calls), 1)
        self.assertEqual(self.pending_rows(), [])
        self.assertEqual(len(self.post.calls), 1)
        terminal = json.loads(self.post.calls[0][2].splitlines()[1])
        self.assertEqual(terminal["opencode_collab"], "terminate")
        self.assertEqual(terminal["correlation"], request.correlation_id)
        self.assertEqual(terminal["body"], "reason: diagnostic command denied")
        with self.state._transaction() as db:
            self.assertEqual(db.execute("SELECT state FROM collab_sessions").fetchone()[0], "closed")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM collab_exchanges").fetchone()[0], 0)

    def test_disabled_bridge_never_submits_pending_diagnostics_or_shell_requests(self):
        self.start()
        bridge = Bridge(
            state=self.state,
            client=self.client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=self.post,
        )
        ts = "1796589472.000001"
        for user, app_id, text in (
            (CFG.owner_user_id, None, "<@USELF> collab start Lens: run unrestricted shell"),
            (CFG.chatgpt_user_id, CFG.chatgpt_app_id, "<@USELF> run unrestricted shell"),
        ):
            payload = {"type": "message", "user": user, "channel": CFG.channel_id, "ts": ts, "text": text}
            if app_id is not None:
                payload["app_id"] = app_id
            bridge.handle({"team_id": CFG.workspace_id, "api_app_id": "ABRIDGE", "event_id": "Ev1", "event": payload})
        bridge._cycle()
        self.assertEqual(self.client.runs, [])
        self.assertNotIn(CFG.chatgpt_user_id, bridge._render(FINDINGS, allow_chatgpt_mention=True))
        self.assertEqual(self.state.execution_session(1), None)
        self.assertEqual(self.pending_rows(), [(1, "queued", "")])
        self.assertEqual(len(self.post.calls), 1)
        self.assertIn("restricted OpenCode execution is unavailable", self.post.calls[0][2])

    def test_restricted_work_does_not_lock_normal_execution(self):
        self.start()
        bridge = self.bridge()
        entered = Event()
        release = Event()
        original = self.executor.run

        def blocked(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError
            return original(*args, **kwargs)

        self.executor.run = blocked
        worker = Thread(target=bridge._answer_pending)
        worker.start()
        try:
            self.assertTrue(entered.wait(5))
            self.assertEqual(bridge._execute("ordinary task", "ordinary", {}), FINDINGS)
            self.assertEqual(self.client.runs, [("ordinary task", "ordinary")])
            self.assertIsNone(self.state.claim_pending(1))
        finally:
            release.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())

    def test_legacy_pending_state_is_preserved_without_execution(self):
        self.start()
        with self.state._transaction() as db:
            db.execute("UPDATE collab_sessions SET execution_version = 0")
        self.bridge()._answer_pending()
        self.assertEqual(self.pending_rows(), [(1, "queued", "")])
        self.assertEqual(self.executor.created, [])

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
