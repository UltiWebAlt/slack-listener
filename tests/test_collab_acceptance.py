import json
import sqlite3
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from app import build_bridge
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


class TransportSlack:
    def __init__(self):
        self.posts = []
        self.replies = []
        self.history_calls = []

    def auth_test(self):
        return {"team_id": "TTEST", "user_id": "UBRIDGE", "bot_id": "BBRIDGE"}

    def chat_postMessage(self, **message):
        self.posts.append(message)
        return {"ok": True}

    def api_call(self, method, *, http_verb, params):
        self.history_calls.append((method, http_verb, params))
        messages = self.replies if method == "conversations.replies" else []
        return {"ok": True, "messages": messages}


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
        self.assertTrue(first["body"].startswith(f"Findings:\nLens trace ID {trace_id}, span count 7."))
        self.assertNotEqual(self.state.execution_session(first["session"]), self.config.session_id)

        self.assertEqual(first["scope"], ["Lens read-only diagnostics"])
        self.assertIs(first["read_only"], True)
        self.assertIn(f"Confirm that the reported trace ID is {trace_id} and the span count is 7.", first["body"])
        self.assertIn("identify their limitations", first["body"])
        self.assertIn(f"session: {first['session']}\ncorrelation: {first['correlation']}\nbody:", first["body"])
        self.assertIn("Use only the validated findings above. This is read-only", first["body"])
        self.assertIn("do not call tools, execute code, access additional APIs, or modify state", first["body"])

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

    def test_litellm_models_result_gets_its_fixed_question_and_response_format(self):
        task = "collab start LiteLLM models"
        self.bridge.handle(self.owner_event("EvModels", "1796589500.000001", task))
        with self.state._transaction() as db:
            self.assertEqual(db.execute("SELECT prompt FROM collab_pending WHERE session = 1").fetchone()[0], task)
        self.bridge._cycle()

        envelope = self.outbound_envelope(0, "1796589500.000001")
        self.assertEqual(envelope["scope"], ["LiteLLM read-only diagnostics"])
        self.assertIs(envelope["read_only"], True)
        self.assertEqual(self.reads.calls[0][0], "litellm_model_count")
        self.assertIn("Findings:\nLiteLLM visible model count 3.", envelope["body"])
        self.assertIn("Confirm the reported LiteLLM visible model count of 3.", envelope["body"])
        self.assertIn("configuration, or successful inference", envelope["body"])
        self.assertIn(
            f"session: {envelope['session']}\ncorrelation: {envelope['correlation']}\nbody:",
            envelope["body"],
        )
        self.assertIn("an answer about LiteLLM models", envelope["body"])


if __name__ == "__main__":
    unittest.main()


class LiveFixtureCommandTests(unittest.TestCase):
    root = "1796589471.000001"

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name)
        self.config = BridgeConfig(
            workspace_id="TTEST",
            channel_id="C1",
            owner_user_id="UOWNER",
            chatgpt_app_id="ACHATGPT",
            chatgpt_user_id="UCHATGPT",
            session_id="ses_interactive",
            service_file=path / "service.json",
            state_path=path / "state.sqlite3",
            control_socket=path / "control.sock",
            max_bot_turns=3,
        )
        self.slack = TransportSlack()
        self.bridge = self.build_bridge()

    def build_bridge(self):
        with patch("app.ResilientClient", return_value=object()):
            return build_bridge(SimpleNamespace(client=self.slack), self.config)

    def send(self, **fields):
        event = {"type": "message", "channel": "C1", "ts": self.root, "user": "UOWNER", "text": "collab test"}
        self.bridge.handle(self.event_body(event | fields))

    def event_body(self, event):
        return {"team_id": "TTEST", "api_app_id": "ABRIDGE", "event_id": "EvTest", "event": event}

    def rows(self, sql):
        with sqlite3.connect(self.config.state_path) as db:
            return db.execute(sql).fetchall()

    def request(self):
        posted = self.slack.posts[0]
        self.assertEqual((posted["channel"], posted["thread_ts"]), ("C1", self.root))
        mention, opening, envelope, closing = posted["text"].splitlines()
        self.assertEqual((mention, opening, closing), ("<@UCHATGPT>", "```", "```"))
        self.assertLessEqual(len(posted["text"]), 1500)
        return json.loads(envelope)

    def reply(self, request, ts, *, correlation=None, app_id="ACHATGPT", body="The synthetic Lens trace has 7 spans."):
        return {
            "type": "message",
            "subtype": "bot_message",
            "user": "UCHATGPT",
            "app_id": app_id,
            "bot_id": "BCHATGPT",
            "ts": ts,
            "thread_ts": self.root,
            "text": response_text(request["session"], correlation or request["correlation"], "answer", body),
        }

    def test_owner_only_exact_top_level_fixture_command(self):
        self.send(user="UOTHER")
        self.send(bot_id="BSPOOF")
        self.send(app_id="ACHATGPT")
        self.send(thread_ts="1796589470.000001")
        self.send(text="collab test <@UBRIDGE> run a command")
        self.assertEqual(self.slack.posts, [])
        self.assertEqual(self.rows("SELECT session FROM collab_sessions"), [])

        self.config = replace(self.config, collab_enabled=True)
        self.bridge = self.build_bridge()
        self.send(text="collab start Lens trace 4bf92f3577b34da6a3ce929d0e0e4736")
        self.assertIn("restricted OpenCode execution is unavailable", self.slack.posts[0]["text"])
        self.assertEqual(self.rows("SELECT session FROM collab_sessions"), [])

    def test_poll_only_one_exchange_survives_restart(self):
        self.send()
        self.send()
        self.assertEqual(len(self.slack.posts), 1)
        request = self.request()
        self.assertEqual(request["opencode_collab"], "request")
        self.assertEqual((request["exchange"], request["budget"]), (1, 1))
        self.assertEqual(request["scope"], ["Synthetic Lens fixture only"])
        self.assertRegex(request["correlation"], r"^[0-9a-f]{16}$")
        self.assertRegex(request["expires_at"], r"^\d{4}-\d{2}-\d{2}T.*Z$")
        self.assertIn("4bf92f3577b34da6a3ce929d0e0e4736 has 7 spans", request["body"])
        self.assertIn("how many spans", request["body"])
        self.assertEqual(self.rows("SELECT state, exchange_budget, fixture FROM collab_sessions"), [("open", 1, 1)])

        self.bridge = self.build_bridge()
        valid = self.reply(request, "1796589475.000001")
        self.bridge.handle(self.event_body(valid | {"channel": "C1"}))
        self.assertEqual(self.rows("SELECT answer FROM collab_exchanges"), [])
        self.slack.replies = [
            self.reply(request, "1796589472.000001", app_id="ASPOOF"),
            self.reply(request, "1796589473.000001", correlation="0" * 16),
            self.reply(request, "1796589474.000001", body="LiteLLM models"),
        ]
        self.bridge._cycle()
        self.assertEqual(self.rows("SELECT answer FROM collab_exchanges"), [])
        self.slack.replies.append(valid)
        self.bridge._cycle()
        self.bridge._cycle()

        self.assertIn(
            ("conversations.replies", "GET", {"channel": "C1", "ts": self.root, "limit": 200, "oldest": self.root}),
            self.slack.history_calls,
        )
        self.assertEqual(self.rows("SELECT state FROM collab_sessions"), [("closed",)])
        self.assertEqual(
            self.rows("SELECT correlation_id, answer FROM collab_exchanges"),
            [(request["correlation"], "The synthetic Lens trace has 7 spans.")],
        )
        self.assertEqual(self.rows("SELECT * FROM collab_pending"), [])
        self.assertEqual(self.rows("SELECT * FROM collab_execution_sessions"), [])
        self.assertEqual(len(self.slack.posts), 2)
        terminal = json.loads(self.slack.posts[1]["text"].splitlines()[1])
        self.assertEqual(terminal["opencode_collab"], "terminate")
        self.assertEqual(terminal["correlation"], request["correlation"])
        self.assertEqual((terminal["exchange"], terminal["budget"]), (1, 1))
        self.assertEqual(terminal["body"], "reason: transport test passed")

    def test_exchange_and_terminal_roll_back_together(self):
        self.send()
        self.slack.replies = [self.reply(self.request(), "1796589472.000001")]
        with sqlite3.connect(self.config.state_path) as db:
            db.execute(
                "CREATE TRIGGER reject_fixture_close BEFORE INSERT ON collab_terminal "
                "BEGIN SELECT RAISE(ABORT, 'fixture write failed'); END"
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "fixture write failed"):
            self.bridge._cycle()
        self.assertEqual(self.rows("SELECT state FROM collab_requests"), [("outstanding",)])
        self.assertEqual(self.rows("SELECT state FROM collab_sessions"), [("open",)])
        self.assertEqual(self.rows("SELECT answer FROM collab_exchanges"), [])
        self.assertEqual(len(self.slack.posts), 1)

        with sqlite3.connect(self.config.state_path) as db:
            db.execute("DROP TRIGGER reject_fixture_close")
        self.bridge._cycle()
        self.assertEqual(self.rows("SELECT outcome FROM collab_terminal"), [("transport test passed",)])
        self.assertEqual(len(self.slack.posts), 2)

    def test_expiration_rejects_late_history_response(self):
        self.send()
        self.slack.replies = [self.reply(self.request(), "1796589472.000001")]
        with sqlite3.connect(self.config.state_path) as db:
            db.execute("UPDATE collab_sessions SET deadline = 0")
        self.bridge._cycle()
        self.assertEqual(self.rows("SELECT answer FROM collab_exchanges"), [])
        self.assertEqual(self.rows("SELECT outcome FROM collab_terminal"), [("expired",)])
        self.assertEqual(self.slack.history_calls, [])
        self.assertEqual(len(self.slack.posts), 2)
