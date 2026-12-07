import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.collab_commands import response_text
from bridge.config import BridgeConfig
from bridge.events import Incoming
from bridge.history import SlackMessage
from bridge.service import Bridge
from bridge.state import State
from tests.test_pending_lifecycle import FakeExecutor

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


def owner(ts="1796589471.922339"):
    return Incoming(
        f"TTEST:C1:{ts}", ts, "<@UBRIDGE> collab start Lens diagnostics: why errors", "owner", "wake", False, "event"
    )


class FakePoller:
    def __init__(self, page=(), advanced=None, error=None):
        self.page = tuple(page)
        self.advanced = advanced
        self.error = error
        self.calls = []

    def poll(self, channel, *, roots, checkpoint):
        self.calls.append((channel, roots, checkpoint))
        if self.error is not None:
            raise self.error
        if self.advanced is not None:
            return self.page, self.advanced
        newest = max((m.ts for m in self.page), default=checkpoint)
        return self.page, newest


class FakeClient:
    def __init__(self, reply=None):
        self.reply = reply if reply is not None else _FINDINGS
        self.runs = []
        self.error = None
        self.empty = False

    def queue(self, text, operation_id, metadata):
        pass

    def run(self, text, operation_id, metadata):
        if self.error is not None:
            raise self.error
        self.runs.append((text, operation_id))
        return None if self.empty else self.reply


class FakePost:
    def __init__(self):
        self.calls = []

    def __call__(self, channel, thread_ts, text):
        self.calls.append((channel, thread_ts, text))


_FINDINGS = "lens: found it. the routing confidence dropped to 0.4"


def reply(ts, session, correlation, *, thread_ts="1796589471.922339", intent="answer", body="lens: found it"):
    text = response_text(session, correlation, intent, body)
    return SlackMessage("C1", ts, thread_ts, text, "ACHATGPT", "UCHATGPT", "BCHATGPT", "bot_message")


class PollCheckpointTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")
        self.post = FakePost()
        self.client = FakeClient()
        self.executor = FakeExecutor(self.client)

    def bridge(self, poller):
        return Bridge(
            state=self.state,
            client=self.client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=self.post,
            poller=poller,
            collaboration_executor=self.executor,
        )

    def start(self):
        with self.state.collaboration(enabled=True) as collab:
            request = collab.start(owner())
        self.assertIsNotNone(request)
        self.request = request
        bridge = self.bridge(FakePoller())
        bridge._answer_pending()
        bridge._flush()
        self.first_envelope = self.posted_envelopes()[0]
        return request

    def checkpoint(self):
        with self.state.collaboration(enabled=True) as collab:
            return collab.checkpoint()

    def posted_envelopes(self):
        return [json.loads(text.splitlines()[-2]) for _, _, text in self.post.calls]

    def test_uses_exact_session_checkpoint_string(self):
        self.start()
        poller = FakePoller()
        self.bridge(poller)._poll()
        self.assertEqual(poller.calls, [("C1", ("1796589471.922339",), "1796589471.922339")])

    def test_never_passes_zero_checkpoint(self):
        self.start()
        poller = FakePoller()
        self.bridge(poller)._poll()
        self.assertNotIn(0.0, [call[2] for call in poller.calls])
        self.assertNotEqual(poller.calls[0][2], "0.000000")

    def test_advances_after_filtering_whole_page(self):
        self.start()
        poller = FakePoller(
            [
                reply("1796589480.000001", self.first_envelope["session"], self.first_envelope["correlation"]),
                reply("1796589481.500000", self.first_envelope["session"], self.first_envelope["correlation"]),
            ],
            advanced="1796589481.500000",
        )
        self.bridge(poller)._poll()
        self.assertEqual(self.checkpoint(), "1796589481.500000")

    def test_failed_poll_does_not_advance(self):
        self.start()
        poller = FakePoller(error=RuntimeError("slack down"))
        with self.assertRaises(RuntimeError):
            self.bridge(poller)._poll()
        self.assertEqual(self.checkpoint(), "1796589471.922339")

    def test_empty_page_holds_checkpoint(self):
        self.start()
        poller = FakePoller()
        self.bridge(poller)._poll()
        self.assertEqual(self.checkpoint(), "1796589471.922339")

    def test_polled_analytical_reply_completes_and_delivers_terminal_once(self):
        self.start()
        poller = FakePoller([reply("1796589480.000001", self.first_envelope["session"], self.first_envelope["correlation"])])
        bridge = self.bridge(poller)
        bridge._cycle()
        bridge._cycle()
        terminal = [envelope for envelope in self.posted_envelopes() if envelope["opencode_collab"] == "terminate"]
        self.assertEqual(len(terminal), 1)
        self.assertIn("diagnostic collaboration completed", terminal[0]["body"])
        self.assertEqual(terminal[0]["correlation"], self.first_envelope["correlation"])
        self.assertEqual(self.state.pending_sessions(), [])
        with self.state._transaction() as db:
            exchanges = db.execute("SELECT session, correlation_id, answer FROM collab_exchanges ORDER BY rowid").fetchall()
            request_state = db.execute(
                "SELECT state FROM collab_requests WHERE session = ? AND correlation_id = ?",
                (self.request.session, self.first_envelope["correlation"]),
            ).fetchone()
        self.assertEqual(
            [(row[0], row[1], row[2]) for row in exchanges],
            [(self.first_envelope["session"], self.first_envelope["correlation"], "lens: found it")],
        )
        self.assertEqual(request_state, ("answered",))
        self.assertEqual(len(self.client.runs), 1)
        self.assertEqual([envelope["opencode_collab"] for envelope in self.posted_envelopes()], ["request", "terminate"])
        self.assertEqual([call[0] for call in self.executor.calls], [f"ses_collaboration_{self.request.session}"])
        self.assertEqual(self.executor.created, [self.request.session])
        self.assertEqual(self.state.execution_session(self.request.session), f"ses_collaboration_{self.request.session}")
        self.assertEqual(self.checkpoint(), "1796589480.000001")

    def test_polled_termination_closes_collaboration_without_another_run(self):
        self.start()
        termination = reply(
            "1796589480.000001",
            self.first_envelope["session"],
            self.first_envelope["correlation"],
            intent="terminate",
            body="",
        )
        poller = FakePoller([termination])
        bridge = self.bridge(poller)

        bridge._cycle()
        bridge._cycle()

        with self.state.collaboration(enabled=True) as collab:
            self.assertEqual(collab.terminal(self.request.session), "terminated by agent")
        terminal = [envelope for envelope in self.posted_envelopes() if envelope["opencode_collab"] == "terminate"]
        self.assertEqual(len(terminal), 1)
        self.assertEqual(terminal[0]["session"], self.first_envelope["session"])
        self.assertEqual(len(self.executor.calls), 1)

    def test_poll_rejects_ambiguous_cross_session_and_cross_thread_replies(self):
        self.start()
        session = self.first_envelope["session"]
        correlation = self.first_envelope["correlation"]
        duplicate_header = reply("1796589480.000001", session, correlation)
        duplicate_header = replace(duplicate_header, text=f"{duplicate_header.text}\ncorrelation: {correlation}")
        wrong_session = reply("1796589480.000002", session + 1, correlation)
        wrong_thread = reply("1796589480.000003", session, correlation, thread_ts="1796589472.000001")
        bridge = self.bridge(FakePoller([duplicate_header, wrong_session, wrong_thread]))
        bridge._cycle()
        bridge._cycle()

        with self.state._transaction() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM collab_exchanges").fetchone(), (0,))
        self.assertEqual(len(self.executor.calls), 1)

    def test_redelivered_page_is_deduplicated(self):
        self.start()
        page = [reply("1796589480.000001", self.first_envelope["session"], self.first_envelope["correlation"])]
        poller = FakePoller(page)
        bridge = self.bridge(poller)
        bridge._cycle()
        poller.page = page
        poller.advanced = "1796589480.000001"
        bridge._cycle()
        in_thread = [envelope for envelope in self.posted_envelopes() if envelope["exchange"] == 2]
        terminal = [envelope for envelope in self.posted_envelopes() if envelope["opencode_collab"] == "terminate"]
        self.assertEqual(len(in_thread), 0)
        self.assertEqual(len(terminal), 1)
        self.assertEqual(len(self.executor.calls), 1)
