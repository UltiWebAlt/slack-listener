import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.collab_commands import response_text
from bridge.config import BridgeConfig
from bridge.diagnostic_executor import DiagnosticExecutor
from bridge.history import HistoryPage, HistoryPoller, SlackMessage
from bridge.service import Bridge
from bridge.state import State


class FixtureReads:
    def __init__(self):
        self.calls = []

    def lens_span_count(self, trace_id, *, deadline):
        self.calls.append(("lens_span_count", trace_id, deadline))
        return 7

    def litellm_model_count(self, *, deadline):
        self.calls.append(("litellm_model_count", deadline))
        return 3


class FixtureSessionFactory:
    def __init__(self):
        self.created = []

    def __call__(self, collaboration_id):
        session_id = f"fixture-opencode-{collaboration_id}"
        self.created.append((collaboration_id, session_id))
        return session_id


class FixtureHistory:
    def __init__(self):
        self.messages = []
        self.calls = []

    def history(self, channel, *, oldest, cursor):
        return HistoryPage(())

    def replies(self, channel, ts, *, oldest, cursor):
        self.calls.append((channel, ts, oldest))
        return HistoryPage(tuple(message for message in self.messages if message.thread_ts == ts))


class FixtureSlack:
    def __init__(self):
        self.posts = []

    def __call__(self, channel, thread_ts, text):
        self.posts.append((channel, thread_ts, text))


class CollaborationTransportAcceptanceTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "state.sqlite3"
        self.config = BridgeConfig(
            workspace_id="TTEST",
            channel_id="C1",
            owner_user_id="UOWNER",
            chatgpt_app_id="ACHATGPT",
            chatgpt_user_id="UCHATGPT",
            session_id="ses_interactive",
            service_file=Path(directory.name) / "service.json",
            state_path=self.path,
            control_socket=Path(directory.name) / "control.sock",
            max_bot_turns=3,
            collab_enabled=True,
        )
        self.state = State(self.path, self.config.max_bot_turns, channel_id=self.config.channel_id)
        self.reads = FixtureReads()
        self.sessions = FixtureSessionFactory()
        self.executor = DiagnosticExecutor(self.sessions, self.reads)
        self.history = FixtureHistory()
        self.slack = FixtureSlack()
        self.bridge = Bridge(
            state=self.state,
            client=object(),
            config=self.config,
            self_user_id="UBRIDGE",
            self_bot_id="BBRIDGE",
            post_reply=self.slack,
            poller=HistoryPoller(self.history),
            collaboration_executor=self.executor,
        )

    def owner_event(self, event_id, ts, text):
        return {
            "team_id": self.config.workspace_id,
            "api_app_id": "ABRIDGE",
            "event_id": event_id,
            "event": {
                "type": "message",
                "channel": self.config.channel_id,
                "ts": ts,
                "text": text,
                "user": self.config.owner_user_id,
            },
        }

    def outbound_envelope(self, index, thread_ts="1796589471.000001"):
        channel, posted_thread, text = self.slack.posts[index]
        self.assertEqual((channel, posted_thread), (self.config.channel_id, thread_ts))
        mention, opening, payload, closing = text.splitlines()
        self.assertEqual(mention, f"<@{self.config.chatgpt_user_id}>")
        self.assertEqual((opening, closing), ("```", "```"))
        envelope = json.loads(payload)
        self.assertEqual(envelope["opencode_collab"], "request")
        self.assertIsInstance(envelope["session"], int)
        self.assertEqual(len(envelope["correlation"]), 16)
        self.assertLessEqual(len(text), 1500)
        return envelope

    def chatgpt_reply(self, ts, envelope, intent, body):
        text = response_text(envelope["session"], envelope["correlation"], intent, body)
        self.history.messages.append(
            SlackMessage(
                self.config.channel_id,
                ts,
                "1796589471.000001",
                text,
                self.config.chatgpt_app_id,
                self.config.chatgpt_user_id,
                "BCHATGPT",
                "bot_message",
            )
        )

    def exchange_count(self):
        with self.state._transaction() as db:
            return db.execute("SELECT COUNT(*) FROM collab_exchanges").fetchone()[0]

    def test_owner_to_chatgpt_to_polled_termination_round_trip(self):
        trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
        task = f"collab start Lens trace {trace_id}"
        unapproved = self.owner_event("EvUnapproved", "1796589470.000001", task)
        unapproved["event"]["user"] = "UOTHER"
        self.bridge.handle(unapproved)
        self.bridge._cycle()
        self.assertEqual((self.sessions.created, self.slack.posts), ([], []))

        self.bridge.handle(self.owner_event("EvStart", "1796589471.000001", task))
        with self.state._transaction() as db:
            pending_task = db.execute("SELECT prompt FROM collab_pending WHERE session = 1").fetchone()[0]
        self.assertEqual(pending_task, task)
        self.bridge._cycle()

        first = self.outbound_envelope(0)
        self.assertEqual(first["session"], 1)
        self.assertEqual(self.sessions.created, [(1, "fixture-opencode-1")])
        self.assertEqual(self.reads.calls[0][:2], ("lens_span_count", trace_id))
        self.assertEqual(first["body"], f"Findings:\nLens trace ID {trace_id}, span count 7.")
        self.assertNotEqual(self.state.execution_session(first["session"]), self.config.session_id)

        report = f"Lens trace {trace_id}"
        invalid = dict(first)
        invalid["correlation"] = "0" * 16
        self.chatgpt_reply("1796589472.000001", invalid, "answer", report)
        self.bridge._cycle()
        self.assertEqual(self.exchange_count(), 0)
        self.assertIn((self.config.channel_id, "1796589471.000001", "1796589471.000001"), self.history.calls)

        self.chatgpt_reply("1796589473.000001", first, "answer", report)
        with self.state._transaction() as db:
            db.execute(
                "CREATE TRIGGER fail_collaboration_queue BEFORE INSERT ON collab_pending "
                "WHEN NEW.prompt = 'Lens trace 4bf92f3577b34da6a3ce929d0e0e4736' "
                "BEGIN SELECT RAISE(ABORT, 'fixture failure'); END"
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "fixture failure"):
            self.bridge._poll()
        self.assertEqual(self.exchange_count(), 0)
        with self.state._transaction() as db:
            db.execute("DROP TRIGGER fail_collaboration_queue")
        self.bridge._cycle()

        with self.state._transaction() as db:
            exchange = db.execute("SELECT session, correlation_id FROM collab_exchanges").fetchone()
            pending = db.execute("SELECT session, correlation, prompt, state FROM collab_pending").fetchone()
        self.assertEqual(tuple(exchange), (first["session"], first["correlation"]))
        self.assertEqual(tuple(pending), (first["session"], first["correlation"], report, "queued"))

        self.bridge._cycle()
        second = self.outbound_envelope(1)
        self.assertEqual(second["session"], first["session"])
        self.assertNotEqual(second["correlation"], first["correlation"])
        self.assertEqual(self.sessions.created, [(1, "fixture-opencode-1")])
        self.assertEqual(self.reads.calls[1][:2], ("lens_span_count", trace_id))

        self.chatgpt_reply("1796589474.000001", second, "terminate", "")
        self.bridge._cycle()
        with self.state.collaboration(enabled=True) as collab:
            self.assertEqual(collab.terminal(first["session"]), "terminated by agent")
        self.assertEqual(len(self.reads.calls), 2)
        self.assertEqual(self.state.execution_session(first["session"]), "fixture-opencode-1")
        self.assertEqual(self.state.pending_sessions(), [])
        terminal = json.loads(self.slack.posts[-1][2].splitlines()[1])
        self.assertEqual(terminal["opencode_collab"], "terminate")
        self.assertEqual(terminal["session"], first["session"])

        second_trace_id = "8d6f3e74e0c743268e705d5b0741d1d2"
        second_task = f"collab start Lens trace {second_trace_id}"
        self.bridge.handle(self.owner_event("EvStart2", "1796589480.000001", second_task))
        self.bridge._cycle()
        next_envelope = self.outbound_envelope(3, "1796589480.000001")
        self.assertEqual(next_envelope["session"], 2)
        self.assertEqual(
            self.state.execution_session(next_envelope["session"]),
            "fixture-opencode-2",
        )
        self.assertEqual(self.sessions.created, [(1, "fixture-opencode-1"), (2, "fixture-opencode-2")])
        self.assertEqual(
            {self.state.execution_session(1), self.state.execution_session(2)},
            {"fixture-opencode-1", "fixture-opencode-2"},
        )


if __name__ == "__main__":
    unittest.main()
