import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bridge.config import load_config
from bridge.service import Bridge, last_assistant_message, split_slack_text
from bridge.state import Decision, State
from tests.test_control import ControlServerTests, FakeBridge, exchange
from tests.test_opencode import ACCEPTED, ATTEMPT, PROOF, Transport, log
from tests.test_service import CFG, owner_body

SESSION = "ses_linked"
MESSAGE = "msg_1796589471_922339"
THREAD = "1796589471.922339"
SECOND = "1796589999.111111"
TEXT = "A" * 1501
PROOF_OPERATION = PROOF[0]["data"]["inboxID"][4:]


class ForwardingBridge(FakeBridge):
    def __init__(self, root_ts=THREAD):
        super().__init__()
        self.root_ts = root_ts
        self.forwarded = []

    def forward(self, session_id, message_id, text, title=None):
        self.forwarded.append((session_id, message_id, text, title))
        return self.root_ts


class ForwardControlTests(unittest.TestCase):
    serve = ControlServerTests.serve

    def send(self, bridge, payload):
        path, server = self.serve(bridge)
        with server:
            return exchange(path, json.dumps(payload).encode())

    def test_forward_response_names_the_new_thread(self):
        bridge = ForwardingBridge()
        response = self.send(bridge, {"text": TEXT, "session_id": SESSION, "message_id": MESSAGE})
        self.assertEqual(response, {"kind": "forwarded", "ok": True, "root_ts": THREAD})
        self.assertEqual(bridge.forwarded, [(SESSION, MESSAGE, TEXT, None)])

    def test_unconfirmed_forward_is_reported_as_not_ok(self):
        bridge = ForwardingBridge(root_ts=None)
        response = self.send(bridge, {"text": TEXT, "session_id": SESSION, "message_id": MESSAGE})
        self.assertEqual(response, {"kind": "forwarded", "ok": False, "root_ts": None})

    def test_invalid_forward_requests_change_nothing(self):
        bridge = ForwardingBridge()
        payloads = (
            {"text": "short", "session_id": SESSION, "message_id": MESSAGE},
            {"text": TEXT, "session_id": "session", "message_id": MESSAGE},
            {"text": TEXT, "session_id": SESSION, "message_id": "message"},
            {"text": TEXT, "session_id": SESSION},
            {"text": TEXT, "session_id": SESSION, "message_id": MESSAGE, "extra": True},
            {"link": THREAD, "session_id": SESSION, "message_id": MESSAGE},
        )
        for payload in payloads:
            with self.subTest(payload=sorted(payload)):
                response = self.send(bridge, payload)
                self.assertEqual(response, {"kind": "error", "root_ts": None, "choices": []})
        self.assertEqual(bridge.forwarded, [])


class LinkedState:
    def __init__(self, links=None):
        self.links = links or {}
        self.claimed = []
        self.bound = None

    def bind(self, workspace_id, channel_id, session_id):
        self.bound = (workspace_id, channel_id, session_id)

    def linked_session(self, root_ts):
        return self.links.get(root_ts)

    def linked_codex_session(self, root_ts):
        return None

    def claim_relay(self, key):
        if key in self.claimed:
            return False
        self.claimed.append(key)
        return True

    def task_redirect(self, root_ts):
        return None


class RecordingPost:
    def __init__(self, ts=THREAD, error=None):
        self.ts = ts
        self.error = error
        self.calls = []

    def __call__(self, channel, thread_ts, text):
        self.calls.append((channel, thread_ts, text))
        if self.error is not None:
            raise self.error


class NewThreadPost:
    def __init__(self, ts=THREAD):
        self.ts = ts
        self.calls = []

    def __call__(self, channel, text):
        self.calls.append((channel, text))
        return self.ts


class RelayClient:
    def __init__(self, reply="model reply"):
        self.answer = reply
        self.replies = []
        self.runs = []
        self.queued = []

    def reply(self, session_id, text, operation_id, metadata):
        self.replies.append((session_id, text, operation_id, metadata))
        return self.answer

    def queue(self, text, operation_id, metadata):
        self.queued.append((text, operation_id, metadata))


class StateLinkTests(unittest.TestCase):
    def test_links_are_persistent_in_both_directions(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            state = State(path, 2, channel_id="CTEST")
            self.assertIsNone(state.linked_session(THREAD))
            state.link_session(SESSION, THREAD, MESSAGE)
            self.assertEqual(state.linked_session(THREAD), SESSION)
            self.assertEqual(state.session_thread(SESSION), THREAD)
            self.assertEqual(state.forwarded_thread(SESSION, MESSAGE), THREAD)
            self.assertIsNone(state.forwarded_thread(SESSION, "msg_other"))
            reopened = State(path, 2, channel_id="CTEST")
            self.assertEqual(reopened.linked_session(THREAD), SESSION)

    def test_invalid_links_are_rejected(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            for session, root, message in (
                ("session", THREAD, MESSAGE),
                (SESSION, THREAD, "message"),
                (SESSION, "", MESSAGE),
            ):
                with self.subTest(session=session, root=root, message=message), self.assertRaises(ValueError):
                    state.link_session(session, root, message)

    def test_a_thread_is_bound_to_one_session_for_good(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            state.link_session(SESSION, THREAD, MESSAGE)
            with self.assertRaises(ValueError):
                state.link_session("ses_other", THREAD, "msg_1796590000_222222")
            with self.assertRaises(ValueError):
                state.link_session(SESSION, SECOND, "msg_1796590000_333333")
            self.assertEqual(state.linked_session(THREAD), SESSION)
            self.assertEqual(state.session_thread(SESSION), THREAD)
            self.assertIsNone(state.session_thread("ses_other"))
            self.assertIsNone(state.linked_session(SECOND))

    def test_a_relay_is_claimed_once(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            self.assertTrue(state.claim_relay("TTEST:CTEST:1.000002"))
            self.assertFalse(state.claim_relay("TTEST:CTEST:1.000002"))

    def test_codex_bindings_are_separate_and_persistent(self):
        first = "12345678-1234-4234-8234-123456789abc"
        second = "22345678-1234-4234-8234-123456789abc"
        with TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            state = State(path, 2, channel_id="CTEST")
            state.link_codex_session(first, THREAD)
            state.link_codex_session(second, SECOND)
            reopened = State(path, 2, channel_id="CTEST")
            self.assertEqual(reopened.linked_codex_session(THREAD), first)
            self.assertEqual(reopened.codex_thread(second), SECOND)
            with self.assertRaises(ValueError):
                reopened.link_codex_session(second, THREAD)


class CodexThreadRelayTests(unittest.TestCase):
    FIRST = "12345678-1234-4234-8234-123456789abc"
    SECOND_SESSION = "22345678-1234-4234-8234-123456789abc"

    def make_bridge(self, state, *, roots=None):
        roots = iter(roots or (THREAD, SECOND))
        posted = NewThreadPost()
        replies = RecordingPost()
        queued = []

        def post_root(channel, text):
            posted(channel, text)
            return next(roots)

        bridge = Bridge(
            state=state,
            client=RelayClient(),
            config=replace(CFG, codex_relay=True),
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=replies,
            post_forward=post_root,
            queue_codex=lambda session, text: queued.append((session, text)) or True,
        )
        return bridge, posted, replies, queued

    def test_two_codex_sessions_get_distinct_threads(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            bridge, posted, _, _ = self.make_bridge(state)
            self.assertEqual(bridge.forward_codex(self.FIRST, "12345678-1234-4234-8234-123456789abd", TEXT), THREAD)
            self.assertEqual(bridge.forward_codex(self.SECOND_SESSION, "22345678-1234-4234-8234-123456789abd", TEXT), SECOND)
            self.assertEqual(state.linked_codex_session(THREAD), self.FIRST)
            self.assertEqual(state.linked_codex_session(SECOND), self.SECOND_SESSION)
            self.assertEqual(len(posted.calls), 2)

    def test_duplicate_turn_is_forwarded_once(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            bridge, posted, replies, _ = self.make_bridge(state)
            turn = "12345678-1234-4234-8234-123456789abd"
            self.assertEqual(bridge.forward_codex(self.FIRST, turn, TEXT), THREAD)
            self.assertEqual(bridge.forward_codex(self.FIRST, turn, TEXT), THREAD)
            self.assertEqual(len(posted.calls), 1)
            self.assertEqual(replies.calls, [])

    def test_linked_codex_reply_routes_to_only_its_session_once(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            state.link_codex_session(self.FIRST, THREAD)
            bridge, _, _, queued = self.make_bridge(state)
            body = owner_body("continue work", ts="100.000111", thread_ts=THREAD)
            bridge.handle(body)
            bridge.handle(body)
            self.assertEqual(queued, [(self.FIRST, "continue work")])

    def test_cross_channel_event_on_linked_root_is_consumed_without_routing(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            state.link_codex_session(self.FIRST, THREAD)
            bridge, _, _, queued = self.make_bridge(state)
            body = owner_body("do not route", ts="100.000112", thread_ts=THREAD)
            body["event"]["channel"] = "COTHER"
            bridge.handle(body)
            self.assertEqual(queued, [])

    def test_unlinked_thread_is_not_routed_to_a_codex_session(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            bridge, _, _, queued = self.make_bridge(state)
            body = owner_body("ordinary bridge input", ts="100.000113", thread_ts=THREAD)
            bridge.handle(body)
            self.assertEqual(queued, [])

    def test_registered_future_provider_uses_its_own_transport_and_binding(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            roots = iter((THREAD,))
            sent = []
            queued = []
            bridge = Bridge(
                state=state,
                client=RelayClient(),
                config=replace(CFG, agent_relay_providers=("taskrunner",)),
                self_user_id="USELF",
                self_bot_id="BSELF",
                post_reply=lambda *args: None,
                post_forward=lambda channel, text: next(roots),
                post_agent=lambda provider, thread, text: sent.append((provider, thread, text)) or THREAD,
                queue_agent=lambda provider, session, text: queued.append((provider, session, text)) or True,
            )
            self.assertEqual(bridge.forward_agent("taskrunner", "job-31", "turn-9", TEXT), THREAD)
            self.assertEqual(state.linked_agent_session("taskrunner", THREAD), "job-31")
            bridge.handle(owner_body("resume job", ts="100.000114", thread_ts=THREAD))
            self.assertEqual(queued, [("taskrunner", "job-31", "resume job")])
            self.assertEqual(sent[0][0], "taskrunner")

    def test_unregistered_provider_is_rejected(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            bridge, _, _, _ = self.make_bridge(state)
            self.assertIsNone(bridge.forward_agent("taskrunner", "job-31", "turn-9", TEXT))


class BridgeForwardTests(unittest.TestCase):
    def bridge(self, state, post_forward):
        return Bridge(
            state=state,
            client=RelayClient(),
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=lambda channel, thread_ts, text: None,
            post_forward=post_forward,
        )

    def test_a_long_reply_becomes_a_thread_root(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            bridge = self.bridge(state, posted)
            self.assertEqual(bridge.forward(SESSION, MESSAGE, TEXT, "Fix the relay"), THREAD)
            self.assertEqual(posted.calls, [("CTEST", f"OpenCode: Fix the relay [{SESSION[-8:]}]\n\n{TEXT}")])
            self.assertEqual(state.linked_session(THREAD), SESSION)
            self.assertEqual(state.session_thread(SESSION), THREAD)

    def test_the_same_reply_is_forwarded_once(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            bridge = self.bridge(state, posted)
            bridge.forward(SESSION, MESSAGE, TEXT)
            self.assertEqual(bridge.forward(SESSION, MESSAGE, TEXT), THREAD)
            self.assertEqual(len(posted.calls), 1)

    def test_later_replies_from_a_session_reuse_its_thread(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            replies = RecordingPost()
            bridge = Bridge(
                state=state,
                client=RelayClient(),
                config=CFG,
                self_user_id="USELF",
                self_bot_id="BSELF",
                post_reply=replies,
                post_forward=posted,
            )
            second = "msg_1796589999_111111"
            self.assertEqual(bridge.forward(SESSION, MESSAGE, TEXT), THREAD)
            self.assertEqual(bridge.forward(SESSION, second, TEXT), THREAD)
            self.assertEqual(len(posted.calls), 1)
            self.assertEqual(replies.calls, [("CTEST", THREAD, TEXT)])
            self.assertEqual(state.forwarded_thread(SESSION, second), THREAD)

    def test_each_session_gets_its_own_thread(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            roots = iter((THREAD, SECOND))

            def new_thread(channel, text):
                posted(channel, text)
                return next(roots)

            bridge = self.bridge(state, new_thread)
            bridge._post_reply = RecordingPost()
            self.assertEqual(bridge.forward(SESSION, MESSAGE, TEXT), THREAD)
            self.assertEqual(bridge.forward("ses_other", "msg_1796590000_222222", TEXT), SECOND)
            self.assertEqual(state.session_thread(SESSION), THREAD)
            self.assertEqual(state.session_thread("ses_other"), SECOND)
            self.assertEqual(len(posted.calls), 2)

    def test_the_bridge_session_is_never_forwarded(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            self.assertIsNone(self.bridge(state, posted).forward(CFG.session_id, MESSAGE, TEXT))
            self.assertEqual(posted.calls, [])

    def test_forwards_are_off_without_a_poster(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            self.assertIsNone(self.bridge(state, None).forward(SESSION, MESSAGE, TEXT))

    def test_an_oversized_forward_binds_the_session_to_the_root(self):
        with TemporaryDirectory() as directory:
            state = State(Path(directory) / "state.db", 2, channel_id="CTEST")
            posted = NewThreadPost()
            replies = RecordingPost()
            bridge = Bridge(
                state=state,
                client=RelayClient(),
                config=CFG,
                self_user_id="USELF",
                self_bot_id="BSELF",
                post_reply=replies,
                post_forward=posted,
            )
            body = "line of the reply\n" * 600
            self.assertEqual(bridge.forward(SESSION, MESSAGE, body, "Split"), THREAD)
            self.assertEqual(len(posted.calls), 1)
            self.assertEqual(state.session_thread(SESSION), THREAD)
            self.assertEqual(state.linked_session(THREAD), SESSION)
            self.assertGreaterEqual(len(replies.calls), 1)
            self.assertTrue(all(call[:2] == ("CTEST", THREAD) for call in replies.calls))
            head = posted.calls[0][1]
            self.assertTrue(head.startswith(f"OpenCode: Split [{SESSION[-8:]}]"))
            self.assertLessEqual(len(head), 3900)
            self.assertEqual(
                head + "".join(call[2] for call in replies.calls), f"OpenCode: Split [{SESSION[-8:]}]\n\n{body}"
            )


def assistant(message_id, text):
    return {"type": "assistant", "id": message_id, "content": [{"type": "text", "text": text}]}


def idle(outcome="succeeded"):
    return {"type": "idle", "outcome": outcome}


class LastAssistantMessageTests(unittest.TestCase):
    def test_returns_the_last_completed_assistant_text(self):
        context = [{"type": "user", "content": "hi"}, assistant("msg_a", "short reply"), idle()]
        self.assertEqual(last_assistant_message(context), ("msg_a", "short reply"))

    def test_returns_none_when_the_session_failed(self):
        self.assertIsNone(last_assistant_message([assistant("msg_a", "text"), idle("failed")]))

    def test_returns_none_without_assistant_text(self):
        self.assertIsNone(last_assistant_message([{"type": "user", "content": "hi"}, idle()]))

    def test_returns_the_most_recent_assistant_message(self):
        context = [assistant("msg_a", "first"), assistant("msg_b", "second"), idle()]
        self.assertEqual(last_assistant_message(context), ("msg_b", "second"))


class SessionRelayTests(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())

    def make(self, sessions, contexts):
        state = State(Path(self.directory) / "state.db", 2, channel_id="CTEST")
        client = SessionClient(sessions, contexts)
        posts = RecordingPost()
        roots = NewThreadSequence()
        bridge = Bridge(
            state=state,
            client=client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=posts,
            post_forward=roots,
        )
        return state, bridge, client, posts, roots

    def test_a_short_reply_becomes_a_thread_root(self):
        sessions = [{"id": SESSION, "title": "Fix the relay", "parentID": None}]
        contexts = {SESSION: [assistant(MESSAGE, "ok"), idle()]}
        state, bridge, _, posts, roots = self.make(sessions, contexts)
        bridge._relay_sessions()
        self.assertEqual(roots.calls, [("CTEST", f"OpenCode: Fix the relay [{SESSION[-8:]}]")])
        self.assertEqual(posts.calls, [("CTEST", THREAD, "ok")])
        self.assertEqual(state.session_thread(SESSION), THREAD)
        self.assertEqual(state.linked_session(THREAD), SESSION)

    def test_the_same_reply_is_relayed_once(self):
        sessions = [{"id": SESSION, "title": "T", "parentID": None}]
        contexts = {SESSION: [assistant(MESSAGE, "ok"), idle()]}
        _, bridge, _, posts, roots = self.make(sessions, contexts)
        bridge._relay_sessions()
        bridge._relay_sessions()
        self.assertEqual(len(roots.calls), 1)
        self.assertEqual(len(posts.calls), 1)

    def test_a_later_reply_reuses_the_same_thread(self):
        sessions = [{"id": SESSION, "title": "T", "parentID": None}]
        contexts = {SESSION: [assistant(MESSAGE, "ok"), idle()]}
        _, bridge, _, posts, roots = self.make(sessions, contexts)
        bridge._relay_sessions()
        second = "msg_second"
        contexts[SESSION] = [assistant(MESSAGE, "ok"), assistant(second, "again"), idle()]
        bridge._relay_sessions()
        self.assertEqual(len(roots.calls), 1)
        self.assertEqual(posts.calls, [("CTEST", THREAD, "ok"), ("CTEST", THREAD, "again")])

    def test_the_bridge_session_and_subagents_are_skipped(self):
        sessions = [
            {"id": CFG.session_id, "title": "bridge", "parentID": None},
            {"id": "ses_child", "title": "sub", "parentID": SESSION},
        ]
        _, bridge, client, posts, roots = self.make(sessions, {})
        bridge._relay_sessions()
        self.assertEqual(roots.calls, [])
        self.assertEqual(posts.calls, [])
        self.assertEqual(client.context_calls, [])

    def test_a_failed_session_posts_nothing(self):
        sessions = [{"id": SESSION, "title": "T", "parentID": None}]
        contexts = {SESSION: [assistant(MESSAGE, "half"), idle("failed")]}
        _, bridge, _, posts, roots = self.make(sessions, contexts)
        bridge._relay_sessions()
        self.assertEqual(roots.calls, [])
        self.assertEqual(posts.calls, [])


class SessionClient:
    def __init__(self, sessions, contexts):
        self._sessions = sessions
        self._contexts = contexts
        self.context_calls = []

    def sessions(self):
        return self._sessions

    def context(self, session_id):
        self.context_calls.append(session_id)
        return self._contexts.get(session_id, [])


class NewThreadSequence:
    def __init__(self):
        self.calls = []
        self._next = 0

    def __call__(self, channel, text):
        self.calls.append((channel, text))
        self._next += 1
        return THREAD if self._next == 1 else SECOND


class SplitSlackTextTests(unittest.TestCase):
    def test_short_text_is_one_part(self):
        self.assertEqual(split_slack_text("short"), ["short"])

    def test_long_text_splits_on_line_boundaries(self):
        line = "x" * 90 + "\n"
        parts = split_slack_text(line * 100)
        self.assertTrue(all(len(part) <= 3900 for part in parts))
        self.assertEqual("".join(parts).replace("\n", ""), (line * 100).replace("\n", ""))
        self.assertGreater(len(parts), 1)

    def test_text_without_newlines_still_splits(self):
        parts = split_slack_text("y" * 9000)
        self.assertEqual([len(part) for part in parts], [3900, 3900, 1200])
        self.assertEqual("".join(parts), "y" * 9000)


class BridgeThreadReplyTests(unittest.TestCase):
    def make(self, links, *, post_forward=True):
        state = LinkedState(links)
        client = RelayClient()
        posted = RecordingPost(error=None)
        posted.replies = posted.calls
        bridge = Bridge(
            state=state,
            client=client,
            config=CFG,
            self_user_id="USELF",
            self_bot_id="BSELF",
            post_reply=lambda channel, thread_ts, text: posted.replies.append((channel, thread_ts, text)),
            post_forward=NewThreadPost() if post_forward else None,
        )
        state.claim = lambda event: Decision("ignore", event.root_ts)
        return bridge, state, client, posted.replies

    def test_an_owner_reply_reaches_the_linked_session(self):
        bridge, state, client, replies = self.make({THREAD: SESSION})
        bridge.handle(owner_body("@opencode what changed?", ts="100.000002", thread_ts=THREAD))
        self.assertEqual(len(client.replies), 1)
        session, text, _, metadata = client.replies[0]
        self.assertEqual((session, text), (SESSION, "@opencode what changed?"))
        self.assertEqual(metadata["thread_ts"], THREAD)
        self.assertTrue(metadata["slack_reply_relay"])
        self.assertEqual(client.runs, [])
        self.assertEqual(replies, [("CTEST", THREAD, "model reply")])
        self.assertEqual(state.claimed, ["TTEST:CTEST:100.000002"])

    def test_two_threads_route_only_to_their_own_sessions(self):
        bridge, _, client, replies = self.make({THREAD: SESSION, SECOND: "ses_other"})
        bridge.handle(owner_body("for the second session", ts="100.000007", thread_ts=SECOND))
        bridge.handle(owner_body("for the first session", ts="100.000008", thread_ts=THREAD))
        self.assertEqual(
            [(session, text) for session, text, _, _ in client.replies],
            [("ses_other", "for the second session"), (SESSION, "for the first session")],
        )
        self.assertEqual([root for _, root, _ in replies], [SECOND, THREAD])
        self.assertEqual(client.runs, [])

    def test_unlinked_threads_keep_their_existing_behavior(self):
        bridge, state, client, _ = self.make({})
        bridge.handle(owner_body("ordinary follow-up", ts="100.000003", thread_ts="200.000001"))
        self.assertEqual(client.replies, [])
        self.assertEqual(state.claimed, [])

    def test_the_relay_is_off_unless_configured(self):
        bridge, _, client, replies = self.make({THREAD: SESSION}, post_forward=False)
        bridge.handle(owner_body("follow-up", ts="100.000006", thread_ts=THREAD))
        self.assertEqual(client.replies, [])
        self.assertEqual(replies, [])

    def test_failed_runs_report_in_the_thread_without_retrying(self):
        bridge, state, client, replies = self.make({THREAD: SESSION})
        client.answer = None
        bridge.handle(owner_body("follow-up", ts="100.000004", thread_ts=THREAD))
        self.assertEqual(replies, [("CTEST", THREAD, "OpenCode did not return a reply.")])
        self.assertEqual(len(client.replies), 1)
        self.assertEqual(len(state.claimed), 1)

    def test_a_missing_reply_is_reported_in_the_thread(self):
        bridge, _, client, replies = self.make({THREAD: SESSION})
        client.answer = None
        bridge.handle(owner_body("follow-up", ts="100.000005", thread_ts=THREAD))
        self.assertEqual(replies, [("CTEST", THREAD, "OpenCode did not return a reply.")])


class RelayTargetTests(unittest.TestCase):
    def test_reply_targets_another_session(self):
        from bridge.opencode import OpenCodeClient

        transport = ReplyTransport()
        client = OpenCodeClient("http://bridge.invalid:8000", "ses_bridge", None, transport=transport)
        with patch("bridge.opencode.uuid4", return_value=ATTEMPT):
            self.assertEqual(client.reply(SESSION, "prompt", PROOF_OPERATION, {}), "A correlated reply")
        self.assertEqual(
            [call["path"] for call in transport.calls], ["/api/event?resume=true", f"/api/session/{SESSION}/synthetic"]
        )
        self.assertTrue(transport.calls[1]["body"]["resume"])

    def test_reply_rejects_an_invalid_session_reference(self):
        from bridge.opencode import OpenCodeClient

        transport = ReplyTransport()
        client = OpenCodeClient("http://bridge.invalid:8000", "ses_bridge", None, transport=transport)
        self.assertIsNone(client.reply("../admin", "prompt", "op-1", {}))
        self.assertEqual(transport.calls, [])


class ReplyTransport(Transport):
    def __init__(self):
        target = [
            dict(event, durable={**event["durable"], "aggregateID": SESSION}, data={**event["data"], "sessionID": SESSION})
            for event in PROOF
        ]
        super().__init__([log(*PROOF, *target), ACCEPTED])


class RelayConfigTests(unittest.TestCase):
    def test_thread_relay_defaults_to_on_and_must_be_boolean(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "bridge.toml"
            base = (
                'workspace_id = "TTEST"\nchannel_id = "CTEST"\nowner_user_id = "UOWNER"\n'
                'chatgpt_app_id = "ACHATGPT"\nchatgpt_user_id = "UJERRY"\nsession_id = "ses_test"\n'
                'service_file = "/nonexistent/service.json"\nstate_path = ".bridge/state.db"\n'
                'control_socket = ".bridge/control.sock"\nmax_bot_turns = 2\n'
            )
            path.write_text(base)
            self.assertTrue(load_config(path).thread_relay)
            path.write_text(base + "thread_relay = false\n")
            self.assertFalse(load_config(path).thread_relay)
            path.write_text(base + 'thread_relay = "yes"\n')
            with self.assertRaises(ValueError):
                load_config(path)


if __name__ == "__main__":
    unittest.main()
