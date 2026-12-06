import unittest
from pathlib import Path

from bridge.config import BridgeConfig
from bridge.events import Incoming, classify, classify_polled

CFG = BridgeConfig(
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


def slack_message(**changes):
    message = {
        "type": "message",
        "channel": "CTEST",
        "ts": "1796577802.730489",
        "user": "UOWNER",
        "app_id": "ACHATGPT",
        "text": "collab request",
    }
    message.update(changes)
    return message


def event_body(**changes):
    event = slack_message(**changes)
    return {
        "type": "event_callback",
        "team_id": "TTEST",
        "api_app_id": "ATEST",
        "event_id": "EvTest",
        "event": event,
    }


class PolledClassificationTests(unittest.TestCase):
    def test_polled_chatgpt_message_is_chatgpt(self):
        result = classify_polled(slack_message(), CFG, "USELF", "BSELF")
        self.assertIsNotNone(result)
        self.assertEqual(result.actor, "chatgpt")
        self.assertEqual(result.source, "poll")
        self.assertEqual(result.app_id, "ACHATGPT")
        self.assertEqual(result.key, "TTEST:CTEST:1796577802.730489")

    def test_polled_and_socket_delivery_share_the_dedup_key(self):
        polled = classify_polled(slack_message(), CFG, "USELF", "BSELF")
        socket = classify(event_body(), CFG, "USELF", "BSELF")
        self.assertEqual(polled.key, socket.key)
        self.assertNotEqual(polled.source, socket.source)

    def test_polled_message_in_thread_uses_thread_root(self):
        result = classify_polled(slack_message(thread_ts="1796577773.964419"), CFG, "USELF", "BSELF")
        self.assertEqual(result.root_ts, "1796577773.964419")
        self.assertTrue(result.in_thread)

    def test_polled_foreign_app_is_rejected(self):
        self.assertIsNone(classify_polled(slack_message(app_id="A0CNVFZGFAT"), CFG, "USELF", "BSELF"))

    def test_polled_human_message_is_owner(self):
        result = classify_polled(slack_message(app_id=None, text="hello"), CFG, "USELF", "BSELF")
        self.assertEqual(result.actor, "owner")

    def test_polled_self_messages_are_rejected(self):
        self.assertIsNone(
            classify_polled(slack_message(user="U0CPAMYHVS6", app_id="A0CNVFZGFAT"), CFG, "U0CPAMYHVS6", "B0CPEJQ8F52")
        )
        self.assertIsNone(classify_polled(slack_message(bot_id="B0CPEJQ8F52", user=None), CFG, "USELF", "B0CPEJQ8F52"))

    def test_polled_subtypes_and_shapes_are_rejected(self):
        self.assertIsNone(classify_polled(slack_message(subtype="message_changed"), CFG, "USELF", "BSELF"))
        self.assertIsNone(classify_polled(slack_message(text="  "), CFG, "USELF", "BSELF"))
        self.assertIsNone(classify_polled(slack_message(channel="COTHER"), CFG, "USELF", "BSELF"))
        self.assertIsNone(classify_polled(slack_message(ts=None), CFG, "USELF", "BSELF"))

    def test_polled_attribution_is_recorded(self):
        result = classify_polled(slack_message(), CFG, "USELF", "BSELF")
        self.assertEqual((result.source, result.app_id, result.user_id), ("poll", "ACHATGPT", "UOWNER"))
        self.assertIsInstance(result, Incoming)
