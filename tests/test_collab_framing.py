import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from bridge.collab_format import MAX_COLLAB_MESSAGE_CHARS, CollabFormatError
from bridge.service import Bridge, slack_post_reply
from bridge.state import State
from tests.test_pending_lifecycle import CFG, FakeClient, FakeExecutor, owner

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
SPAN_COUNT = 7
FINDING = f"Lens fixture trace ID {TRACE_ID}, span count {SPAN_COUNT}."
OVERSIZED_REPORT = f"{FINDING}\n" + ('<@UOTHER> <!channel> ``` " \\ 🚀\n' * 1000)


class CollaborationFramingTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.state = State(Path(directory.name) / "state.db", CFG.max_bot_turns, channel_id=CFG.channel_id)
        self.slack = Mock()

    def bridge(self, config=CFG):
        return Bridge(
            state=self.state,
            client=FakeClient(),
            config=config,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=slack_post_reply(self.slack),
            collaboration_executor=FakeExecutor(FakeClient()),
        )

    def stage_report(self):
        with self.state.collaboration(enabled=True) as collab:
            request = collab.start(owner())
        self.state.claim_pending(request.session)
        self.state.answer_pending(request.session, OVERSIZED_REPORT)
        with self.state.collaboration(enabled=True) as collab:
            (delivery,) = collab.peek()
        return delivery

    def test_oversized_report_posts_once_with_valid_json_and_one_mention(self):
        self.assertGreaterEqual(len(OVERSIZED_REPORT), 20_000)
        bridge = self.bridge()
        delivery = self.stage_report()
        original = json.loads(delivery.text)

        bridge._flush()
        bridge._flush()

        self.slack.chat_postMessage.assert_called_once()
        kwargs = self.slack.chat_postMessage.call_args.kwargs
        self.assertEqual((kwargs["channel"], kwargs["thread_ts"]), (CFG.channel_id, delivery.thread_ts))
        text = kwargs["text"]
        self.assertLessEqual(len(text), MAX_COLLAB_MESSAGE_CHARS)
        self.assertEqual(text.count(FINDING), 1)
        self.assertEqual(text.count("<@"), 1)
        self.assertNotIn("<!channel>", text)
        self.assertEqual(text.count("```"), 2)
        mention, opening, block, closing = text.splitlines()
        self.assertEqual(mention, f"<@{CFG.chatgpt_user_id}>")
        self.assertEqual((opening, closing), ("```", "```"))
        payload = json.loads(block)
        self.assertEqual(payload["opencode_collab"], "request")
        self.assertTrue(payload["body"].startswith(f"Findings:\n{FINDING}"))
        self.assertTrue(payload["body"].endswith("[truncated]"))
        self.assertIn("<@UOTHER> <!channel> ```", payload["body"])
        self.assertEqual({**payload, "body": original["body"]}, original)
        self.assertEqual(payload["scope"], ["Lens read-only diagnostics"])
        self.assertEqual((payload["exchange"], payload["budget"]), (1, 5))
        self.assertEqual(bridge._client.runs, [])

    def test_impossible_limit_fails_without_posting_or_acknowledging(self):
        bridge = self.bridge(replace(CFG, collab_message_limit=30))
        delivery = self.stage_report()

        with self.assertRaisesRegex(CollabFormatError, "cannot fit in 30 characters"):
            bridge._flush()

        self.slack.chat_postMessage.assert_not_called()
        self.assertEqual([row[0] for row in self.state.outbox()], [delivery.key])

    def test_malformed_envelope_is_rejected_before_transport(self):
        bridge = self.bridge()
        with (
            patch.object(self.state, "outbox", return_value=[("envelope:1:x", "C1", "1.000001", "{}")]),
            self.assertRaisesRegex(CollabFormatError, "Invalid collaboration request envelope"),
        ):
            bridge._flush()

        self.slack.chat_postMessage.assert_not_called()

    def test_legacy_queued_report_is_reframed(self):
        bridge = self.bridge()
        delivery = self.stage_report()
        legacy_text = f"collab request\n{OVERSIZED_REPORT}\n\n```\n{delivery.text}\n```"
        self.state.stage_collaboration(
            [(delivery.key, legacy_text, delivery.payload)],
            fallback_thread=delivery.thread_ts,
            consume=(delivery.key,),
        )

        bridge._flush()

        self.slack.chat_postMessage.assert_called_once()
        text = self.slack.chat_postMessage.call_args.kwargs["text"]
        self.assertEqual(text.count(FINDING), 1)
        self.assertLessEqual(len(text), MAX_COLLAB_MESSAGE_CHARS)
        self.assertEqual(json.loads(text.splitlines()[2])["correlation"], json.loads(delivery.text)["correlation"])
