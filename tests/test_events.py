import tomllib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.config import BridgeConfig, load_config
from bridge.events import Incoming, classify


class EventTests(unittest.TestCase):
    cfg = BridgeConfig(
        workspace_id="TTEST",
        channel_id="CTEST",
        owner_user_id="UOWNER",
        chatgpt_app_id="ACHATGPT",
        chatgpt_user_id="UCHATGPT",
        session_id="ses_test",
        service_file=Path("/nonexistent/service.json"),
        state_path=Path(".bridge/state.db"),
        control_socket=Path(".bridge/control.sock"),
        max_bot_turns=2,
    )

    def classify(self, event_changes=None, **envelope_changes):
        body = {
            "type": "event_callback",
            "team_id": "TTEST",
            "api_app_id": "ATEST",
            "event_id": "EvTest",
            "event": {
                "type": "message",
                "channel": "CTEST",
                "user": "UOWNER",
                "ts": "100.000001",
                "text": "hello",
                **(event_changes or {}),
            },
            **envelope_changes,
        }
        return classify(body, self.cfg, "USELF", "BSELF")

    def test_classification(self):
        cases = [
            ("owner plain", {}, {}, ("owner", "queue")),
            ("owner mention", {"text": " <@USELF> "}, {}, ("owner", "wake")),
            ("owner request", {"text": "<@USELF> please review"}, {}, ("owner", "wake")),
            ("owner continue", {"text": "continue"}, {}, ("owner", "continue")),
            ("owner leading whitespace", {"text": " \ncontinue"}, {}, ("owner", "queue")),
            ("owner trailing whitespace", {"text": "continue\t "}, {}, ("owner", "queue")),
            ("owner not exact", {"text": "continue please"}, {}, ("owner", "queue")),
            ("case sensitive", {"text": "Continue"}, {}, ("owner", "queue")),
            ("different token", {"text": "<@USELF2> <@BSELF>"}, {}, ("owner", "queue")),
            ("token with suffix", {"text": "<@USELF|OpenCode>"}, {}, ("owner", "queue")),
            (
                "modern bot continue",
                {"bot_id": "BCHATGPT", "user": "UCHATGPT", "app_id": "ACHATGPT", "text": "continue"},
                {},
                ("chatgpt", "queue"),
            ),
            (
                "legacy bot mention",
                {
                    "subtype": "bot_message",
                    "bot_id": "BCHATGPT",
                    "user": None,
                    "app_id": "ACHATGPT",
                    "text": "<@USELF>",
                },
                {},
                ("chatgpt", "wake"),
            ),
            (
                "bot follow-up",
                {
                    "bot_id": "BCHATGPT",
                    "user": "UCHATGPT",
                    "app_id": "ACHATGPT",
                    "text": "Follow-up for <@USELF>: clarify",
                },
                {},
                ("chatgpt", "wake"),
            ),
            ("chatgpt app mention", {"app_id": "ACHATGPT", "text": "<@USELF>"}, {}, ("chatgpt", "wake")),
            ("chatgpt app plain", {"app_id": "ACHATGPT", "text": "hello"}, {}, ("chatgpt", "queue")),
            ("chatgpt app continue", {"app_id": "ACHATGPT", "text": "continue"}, {}, ("chatgpt", "queue")),
            ("owner app mention", {"app_id": "AOWNER", "text": "<@USELF>"}, {}, None),
            ("other app owner", {"app_id": "AOTHER", "text": "hello"}, {}, None),
            ("other app other user", {"app_id": "AOTHER", "user": "UREADER"}, {}, None),
            ("self user with chatgpt app", {"app_id": "ACHATGPT", "user": "USELF"}, {}, None),
            ("self bot with chatgpt app", {"bot_id": "BSELF", "app_id": "ACHATGPT"}, {}, None),
            ("owner with configured bot marker", {"bot_id": "BCHATGPT", "text": "continue"}, {}, None),
            ("self with configured bot marker", {"bot_id": "BCHATGPT", "user": "USELF"}, {}, None),
            ("edit", {"subtype": "message_changed"}, {}, None),
            ("delete", {"subtype": "message_deleted"}, {}, None),
            ("self user", {"user": "USELF"}, {}, None),
            ("self bot", {"bot_id": "BSELF"}, {}, None),
            ("other user", {"user": "UREADER"}, {}, None),
            ("wrong channel", {"channel": "COTHER"}, {}, None),
            ("wrong workspace", {}, {"team_id": "TOTHER"}, None),
            ("unknown bot", {"bot_id": "BOTHER", "user": "UCHATGPT"}, {}, None),
            ("owner with unknown bot marker", {"bot_id": "BOTHER"}, {}, None),
            ("owner with empty bot marker", {"bot_id": None}, {}, None),
            ("owner with legacy bot marker", {"subtype": "bot_message"}, {}, None),
            ("missing delivery ID", {}, {"event_id": None}, None),
            ("missing app ID", {}, {"api_app_id": None}, None),
            ("missing workspace ID", {}, {"team_id": None}, None),
            ("missing message ts", {"ts": None}, {}, None),
            ("missing channel", {"channel": None}, {}, None),
            ("missing type", {"type": None}, {}, None),
            ("app mention", {"type": "app_mention", "text": "<@USELF>"}, {}, None),
            ("empty text", {"text": " \n "}, {}, None),
            ("non-text", {"text": []}, {}, None),
        ]
        for name, event, envelope, expected in cases:
            with self.subTest(name=name):
                result = self.classify(event, **envelope)
                if expected is None:
                    self.assertIsNone(result)
                else:
                    actor, intent = expected
                    self.assertEqual(
                        result,
                        Incoming(
                            "TTEST:CTEST:100.000001",
                            "100.000001",
                            event.get("text", "hello"),
                            actor,
                            intent,
                            False,
                            "event",
                            event.get("app_id"),
                        ),
                    )

    def test_direct_messages_from_the_owner_are_accepted(self):
        event = {"channel": "DTEST", "channel_type": "im"}
        self.assertEqual(
            self.classify(event),
            Incoming("TTEST:DTEST:100.000001", "100.000001", "hello", "owner", "wake", False, "event", None),
        )
        mention = {"channel": "DTEST", "channel_type": "im", "text": "<@USELF> fix it"}
        self.assertEqual(self.classify(mention).intent, "wake")

    def test_direct_messages_from_anyone_else_are_ignored(self):
        for changes in (
            {"channel": "DTEST", "channel_type": "im", "user": "UREADER"},
            {"channel": "DTEST", "channel_type": "im", "bot_id": "BOTHER"},
            {"channel": "DTEST"},
            {"channel": "DTEST", "channel_type": "im", "subtype": "bot_message"},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(self.classify(changes))

    def test_thread_routing(self):
        self.assertEqual(self.classify().root_ts, "100.000001")
        reply = self.classify({"thread_ts": "99.000002", "text": "continue"})
        self.assertEqual(reply.root_ts, "99.000002")
        self.assertTrue(reply.in_thread)
        self.assertEqual(reply.intent, "continue")
        self.assertEqual(self.classify({"thread_ts": "100.000001"}).root_ts, "100.000001")
        self.assertFalse(self.classify({"thread_ts": "100.000001"}).in_thread)
        self.assertIsNone(self.classify({"thread_ts": ""}))
        self.assertIsNone(self.classify({"thread_ts": "  "}))
        self.assertIsNone(self.classify({"thread_ts": 99.0}))

    def test_key_uses_message_identity_not_delivery_envelope(self):
        first = self.classify()
        redelivery = self.classify({"event_ts": "101.000001"}, event_id=None)
        other_envelope = self.classify(event_id="EvOther", api_app_id="AOTHER")
        other_message = self.classify({"ts": "100.000002"})
        self.assertEqual(redelivery.key, first.key)
        self.assertEqual(other_envelope.key, first.key)
        self.assertNotEqual(other_message.key, first.key)


class ConfigTests(unittest.TestCase):
    example = Path(__file__).resolve().parents[1] / "bridge.toml.example"
    valid = """workspace_id = "TTEST"
channel_id = "CTEST"
owner_user_id = "UOWNER"
chatgpt_app_id = "ACHATGPT"
chatgpt_user_id = "UCHATGPT"
session_id = "ses_test"
service_file = "/nonexistent/service.json"
state_path = ".bridge/state.db"
control_socket = ".bridge/control.sock"
"""

    def test_config(self):
        with self.example.open("rb") as file:
            self.assertEqual(tomllib.load(file)["max_bot_turns"], 10)
        with self.assertRaises(ValueError):
            load_config(self.example)

        with TemporaryDirectory() as folder:
            path = Path(folder) / "bridge.toml"
            path.write_text(self.valid + "max_bot_turns = 2\n", encoding="utf-8")
            self.assertEqual(
                load_config(path),
                BridgeConfig(
                    workspace_id="TTEST",
                    channel_id="CTEST",
                    owner_user_id="UOWNER",
                    chatgpt_app_id="ACHATGPT",
                    chatgpt_user_id="UCHATGPT",
                    session_id="ses_test",
                    service_file=Path("/nonexistent/service.json"),
                    state_path=Path(folder) / ".bridge/state.db",
                    control_socket=Path(folder) / ".bridge/control.sock",
                    max_bot_turns=2,
                ),
            )
            for cap in ("", "max_bot_turns = true", "max_bot_turns = 0", "max_bot_turns = -1", 'max_bot_turns = "2"'):
                with self.subTest(cap=cap):
                    path.write_text(self.valid + cap + "\n", encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "max_bot_turns"):
                        load_config(path)

    def test_config_rejects_invalid_fields(self):
        cases = (
            ('workspace_id = "TTEST"', "", "workspace_id"),
            ('channel_id = "CTEST"', 'channel_id = " "', "channel_id"),
            ('owner_user_id = "UOWNER"', "owner_user_id = 3", "owner_user_id"),
            ('service_file = "/nonexistent/service.json"', 'service_file = " "', "service_file"),
            ('state_path = ".bridge/state.db"', 'state_path = ""', "state_path"),
            ('state_path = ".bridge/state.db"', 'state_path = " state.db"', "state_path"),
            ('control_socket = ".bridge/control.sock"', 'control_socket = "\\u0000"', "control_socket"),
            ('chatgpt_app_id = "ACHATGPT"', 'chatgpt_app_id = "BCHATGPT"', "chatgpt_app_id"),
            ('channel_id = "CTEST"', 'channel_id = "CTEST"\nunexpected = true', "unknown"),
        )
        with TemporaryDirectory() as folder:
            path = Path(folder) / "bridge.toml"
            for old, replacement, field in cases:
                with self.subTest(field=field):
                    path.write_text(self.valid.replace(old, replacement) + "max_bot_turns = 2\n", encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, field):
                        load_config(path)
