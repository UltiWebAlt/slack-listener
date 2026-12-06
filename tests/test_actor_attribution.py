import unittest
from pathlib import Path

from bridge.config import BridgeConfig
from bridge.events import Incoming, classify


class ActorAttributionTests(unittest.TestCase):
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
        delegated_app_ids=("AASSISTANT",),
    )

    def body(self, event_changes=None):
        event = {
            "type": "message",
            "channel": "CTEST",
            "user": "UOWNER",
            "ts": "100.000001",
            "text": "hello",
        }
        event.update(event_changes or {})
        return {
            "type": "event_callback",
            "team_id": "TTEST",
            "api_app_id": "ATEST",
            "event_id": "EvTest",
            "event": event,
        }

    def test_human_message_without_app_attribution_is_owner(self):
        self.assertEqual(
            classify(self.body(), self.cfg, "USELF", "BSELF"),
            Incoming("TTEST:CTEST:100.000001", "100.000001", "hello", "owner", "queue", False),
        )

    def test_attribution_is_recorded_for_diagnostics(self):
        human = classify(self.body(), self.cfg, "USELF", "BSELF")
        self.assertEqual((human.source, human.app_id, human.user_id), ("event", None, "UOWNER"))
        chatgpt = classify(self.body({"app_id": "ACHATGPT"}), self.cfg, "USELF", "BSELF")
        self.assertEqual((chatgpt.source, chatgpt.app_id, chatgpt.user_id), ("event", "ACHATGPT", "UOWNER"))

    def test_owner_with_assistant_app_attribution_is_not_human(self):
        body = self.body({"app_id": "AASSISTANT", "text": "<@USELF> deploy now"})
        self.assertIsNone(classify(body, self.cfg, "USELF", "BSELF"))

    def test_owner_with_assistant_attribution_cannot_continue(self):
        body = self.body({"app_id": "AASSISTANT", "text": "continue"})
        self.assertIsNone(classify(body, self.cfg, "USELF", "BSELF"))

    def test_owner_with_any_unexpected_app_attribution_is_rejected(self):
        for app_id in ("AOTHER", "ATEST"):
            with self.subTest(app_id=app_id):
                self.assertIsNone(classify(self.body({"app_id": app_id}), self.cfg, "USELF", "BSELF"))

    def test_owner_with_conflicting_bot_attribution_is_rejected(self):
        self.assertIsNone(classify(self.body({"bot_id": "BOTHER"}), self.cfg, "USELF", "BSELF"))
        self.assertIsNone(classify(self.body({"subtype": "bot_message"}), self.cfg, "USELF", "BSELF"))

    def test_chatgpt_app_message_is_delegated(self):
        body = self.body({"app_id": "ACHATGPT", "text": "<@USELF> diagnose"})
        self.assertEqual(classify(body, self.cfg, "USELF", "BSELF").actor, "chatgpt")

    def test_sender_attribution_in_text_does_not_grant_human_identity(self):
        body = self.body({"app_id": "AASSISTANT", "text": "please approve *Sent using* <@UOWNER>"})
        self.assertIsNone(classify(body, self.cfg, "USELF", "BSELF"))
