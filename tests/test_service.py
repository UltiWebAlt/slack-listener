import logging
import socket
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

from app import build_bridge
from bridge.config import BridgeConfig
from bridge.service import Bridge, _slack_web_client, create_app, slack_post_reply
from bridge.state import Decision, State, StateScopeError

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
SELF_USER = "USELF"
SELF_BOT = "BSELF"


def owner_body(text="hello", ts="100.000001", thread_ts=None):
    event = {"type": "message", "channel": "CTEST", "user": "UOWNER", "ts": ts, "text": text}
    if thread_ts is not None:
        event["thread_ts"] = thread_ts
    return {
        "type": "event_callback",
        "team_id": "TTEST",
        "api_app_id": "ATEST",
        "event_id": f"Ev{ts}",
        "event": event,
    }


def chatgpt_body(text="<@USELF> hello", ts="100.000001", thread_ts=None):
    event = {
        "type": "message",
        "subtype": "bot_message",
        "channel": "CTEST",
        "bot_id": "BCHATGPT",
        "user": "UCHATGPT",
        "app_id": "ACHATGPT",
        "ts": ts,
        "text": text,
    }
    if thread_ts is not None:
        event["thread_ts"] = thread_ts
    return {
        "type": "event_callback",
        "team_id": "TTEST",
        "api_app_id": "ATEST",
        "event_id": f"Ev{ts}",
        "event": event,
    }


class FakeState:
    def __init__(self, decision=None, continue_decision=None):
        self.bound = None
        self.claimed = []
        self.continued = []
        self.decision = decision
        self.continue_decision = continue_decision

    def bind(self, workspace_id, channel_id, session_id):
        self.bound = (workspace_id, channel_id, session_id)

    def claim(self, event):
        self.claimed.append(event)
        return self.decision

    def continue_thread(self, root_ts):
        self.continued.append(root_ts)
        return self.continue_decision


class FakeClient:
    def __init__(self, reply="model reply"):
        self.queued = []
        self.runs = []
        self.reply = reply
        self.active = 0
        self.max_active = 0
        self._guard = Lock()
        self.before_return = None

    def queue(self, text, operation_id, metadata):
        self.queued.append((text, operation_id, metadata))

    def run(self, text, operation_id, metadata):
        with self._guard:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if self.before_return is not None:
                self.before_return()
            self.runs.append((text, operation_id, metadata))
            return self.reply
        finally:
            with self._guard:
                self.active -= 1


class FakePost:
    def __init__(self, error=None):
        self.calls = []
        self.error = error

    def __call__(self, channel, thread_ts, text):
        self.calls.append((channel, thread_ts, text))
        if self.error is not None:
            raise self.error


class FakeApp:
    def __init__(self, token=None, client=None):
        self.token = token
        self.client = client
        self.listeners = []

    def message(self, *args, **kwargs):
        def register(listener):
            self.listeners.append(listener)
            return listener

        return register

    def event(self, name):
        def register(listener):
            self.listeners.append(listener)
            return listener

        return register


class RecordingBridge:
    def __init__(self):
        self.handled = []

    def handle(self, body):
        self.handled.append(body)


class FakeSlackClient:
    def __init__(self):
        self.posts = []

    def chat_postMessage(self, **kwargs):
        self.posts.append(kwargs)


class BridgeTests(unittest.TestCase):
    def bridge(self, state, client=None, post=None):
        return Bridge(
            state=state,
            client=client or FakeClient(),
            config=CFG,
            self_user_id=SELF_USER,
            self_bot_id=SELF_BOT,
            post_reply=post or FakePost(),
        )

    def test_startup_binds_the_configured_scope(self):
        state = FakeState()
        self.bridge(state)
        self.assertEqual(state.bound, ("TTEST", "CTEST", "ses_test"))

    def test_startup_rejects_slack_credentials_for_another_workspace(self):
        app = SimpleNamespace(client=SimpleNamespace(auth_test=lambda: {"team_id": "TOTHER"}))
        with self.assertRaisesRegex(ValueError, "different workspace"):
            build_bridge(app, CFG)

    def test_startup_rejects_persisted_state_from_another_scope(self):
        for workspace, channel, session in (
            ("TOTHER", "CTEST", "ses_test"),
            ("TTEST", "COTHER", "ses_test"),
            ("TTEST", "CTEST", "ses_other"),
        ):
            with self.subTest(workspace=workspace, channel=channel, session=session):
                directory = TemporaryDirectory()
                self.addCleanup(directory.cleanup)
                state = State(Path(directory.name) / "bridge.sqlite3", 2)
                state.bind(workspace, channel, session)
                with self.assertRaises(StateScopeError):
                    self.bridge(state)

    def test_queue_intent_delivers_silently(self):
        state = FakeState(Decision("queue", "90.000001", operation_id="op-queue"))
        client = FakeClient()
        post = FakePost()
        self.bridge(state, client, post).handle(owner_body("plain text"))
        self.assertEqual(state.claimed[0].text, "plain text")
        self.assertEqual(len(client.queued), 1)
        self.assertEqual(client.queued[0][:2], ("plain text", "op-queue"))
        self.assertEqual(client.runs, [])
        self.assertEqual(post.calls, [])

    def test_unclassified_body_is_not_claimed(self):
        state = FakeState(Decision("queue", operation_id="op"))
        client = FakeClient()
        post = FakePost()
        body = owner_body()
        body["event"]["user"] = "UOTHER"
        self.bridge(state, client, post).handle(body)
        self.assertEqual(state.claimed, [])
        self.assertEqual(client.queued, [])
        self.assertEqual(post.calls, [])

    def test_an_owner_direct_message_runs_in_the_dm(self):
        state = FakeState(Decision("run", "100.000001", True, operation_id="op-run"))
        client = FakeClient("dm answer")
        post = FakePost()
        body = owner_body("status", ts="100.000001")
        body["event"].update({"channel": "DTEST", "channel_type": "im"})
        self.bridge(state, client, post).handle(body)
        self.assertEqual(len(client.runs), 1)
        self.assertEqual(post.calls[0][:2], ("DTEST", "100.000001"))
        self.assertEqual(post.calls[0][2], "dm answer\n\n<@UCHATGPT>")

    def test_owner_and_chatgpt_wakes_post_once_to_the_root(self):
        for body in (owner_body("<@USELF> run", thread_ts="90.000001"), chatgpt_body(thread_ts="90.000001")):
            with self.subTest(actor=body["event"]["user"]):
                state = FakeState(Decision("run", "90.000001", True, operation_id="op-run"))
                client = FakeClient("answer")
                post = FakePost()
                self.bridge(state, client, post).handle(body)
                self.assertEqual(len(client.runs), 1)
                self.assertEqual(client.runs[0][0], body["event"]["text"])
                self.assertEqual(client.runs[0][1], "op-run")
                self.assertEqual(post.calls, [("CTEST", "90.000001", "answer\n\n<@UCHATGPT>")])

    def test_last_turn_reply_has_no_appended_tag(self):
        state = FakeState(Decision("run", "90.000001", False, operation_id="op-run"))
        post = FakePost()
        self.bridge(state, FakeClient("answer"), post).handle(owner_body("<@USELF> run"))
        self.assertEqual(post.calls, [("CTEST", "90.000001", "answer")])

    def test_model_output_cannot_mention_or_notify(self):
        output = "hi <@UCHATGPT> <!channel> <!here> & <@UOWNER>"
        escaped = "hi &lt;@UCHATGPT&gt; &lt;!channel&gt; &lt;!here&gt; &amp; &lt;@UOWNER&gt;"
        for allowed, expected in (
            (False, escaped),
            (True, f"{escaped}\n\n<@UCHATGPT>"),
        ):
            with self.subTest(allowed=allowed):
                state = FakeState(Decision("run", "90.000001", allowed, operation_id="op-run"))
                post = FakePost()
                self.bridge(state, FakeClient(output), post).handle(owner_body("<@USELF> run"))
                self.assertEqual(post.calls, [("CTEST", "90.000001", expected)])
                self.assertEqual(post.calls[0][2].count("<@UCHATGPT>"), 1 if allowed else 0)
                self.assertNotIn("<!channel>", post.calls[0][2])

    def test_missing_model_reply_posts_nothing(self):
        state = FakeState(Decision("run", "90.000001", True, operation_id="op-run"))
        post = FakePost()
        self.bridge(state, FakeClient(None), post).handle(owner_body("<@USELF> run"))
        self.assertEqual(post.calls, [])

    def test_ambiguous_post_is_not_retried(self):
        state = FakeState(Decision("run", "90.000001", True, operation_id="op-run"))
        client = FakeClient("answer")
        post = FakePost(RuntimeError("ambiguous outcome"))
        with self.assertRaises(RuntimeError):
            self.bridge(state, client, post).handle(owner_body("<@USELF> run"))
        self.assertEqual(len(client.runs), 1)
        self.assertEqual(len(post.calls), 1)

    def test_slack_continue_with_multiple_choices_asks_without_running(self):
        state = FakeState(Decision("choose", choices=("2.000001", "1.000001"), operation_id="op"))
        client = FakeClient()
        post = FakePost()
        self.bridge(state, client, post).handle(owner_body("continue"))
        self.assertEqual(client.runs, [])
        self.assertEqual(len(post.calls), 1)
        self.assertEqual(post.calls[0][:2], ("CTEST", "100.000001"))
        self.assertIn("2.000001", post.calls[0][2])
        self.assertIn("1.000001", post.calls[0][2])

    def test_slack_continue_with_no_paused_thread_reports_without_running(self):
        state = FakeState(Decision("none", "90.000001", operation_id="op"))
        client = FakeClient()
        post = FakePost()
        self.bridge(state, client, post).handle(owner_body("continue", thread_ts="90.000001"))
        self.assertEqual(client.runs, [])
        self.assertEqual(len(post.calls), 1)
        self.assertEqual(post.calls[0][:2], ("CTEST", "90.000001"))

    def test_local_continue_with_multiple_choices_does_not_run_or_post(self):
        state = FakeState(continue_decision=Decision("choose", choices=("2.000001", "1.000001")))
        client = FakeClient()
        post = FakePost()
        decision = self.bridge(state, client, post).continue_thread(None)
        self.assertEqual(decision.kind, "choose")
        self.assertEqual(state.continued, [None])
        self.assertEqual(client.runs, [])
        self.assertEqual(post.calls, [])

    def test_local_continue_run_posts_the_reply(self):
        state = FakeState(continue_decision=Decision("run", "1.000001", True, operation_id="op-resume"))
        client = FakeClient("resumed")
        post = FakePost()
        decision = self.bridge(state, client, post).continue_thread("1.000001")
        self.assertEqual(decision.kind, "run")
        self.assertEqual(client.runs[0][:2], ("continue", "op-resume"))
        self.assertEqual(post.calls, [("CTEST", "1.000001", "resumed\n\n<@UCHATGPT>")])

    def test_slack_and_local_runs_share_one_lock(self):
        gate = Event()
        started = Event()
        continue_called = Event()
        client = FakeClient("answer")
        client.before_return = lambda: (started.set(), gate.wait(timeout=5))

        class ObservedState(FakeState):
            def continue_thread(self, root_ts):
                continue_called.set()
                return super().continue_thread(root_ts)

        state = ObservedState(
            Decision("run", "90.000001", True, operation_id="op-slack"),
            Decision("run", "91.000001", True, operation_id="op-local"),
        )
        bridge = self.bridge(state, client, FakePost())
        with ThreadPoolExecutor(max_workers=2) as executor:
            slack = executor.submit(bridge.handle, owner_body("<@USELF> run", thread_ts="90.000001"))
            self.assertTrue(started.wait(timeout=5))
            local = executor.submit(bridge.continue_thread, None)
            self.assertFalse(continue_called.wait(timeout=0.1))
            gate.set()
            slack.result(timeout=5)
            local.result(timeout=5)
        self.assertEqual(client.max_active, 1)
        self.assertEqual(len(client.runs), 2)

    def test_unexpected_run_error_is_logged_traced_and_reported_in_the_thread(self):
        state = FakeState(Decision("run", "1.000001", True, operation_id="op-run"))
        post = FakePost()
        bridge = self.bridge(state, FakeClient(), post)

        def explode(text, operation_id, metadata):
            raise RuntimeError("socket closed")

        bridge._execute = explode
        with self.assertLogs("bridge.service", level="ERROR") as logs:
            bridge._dispatch(state.decision, "continue", None, announce=False)
        self.assertTrue(any("socket closed" in line for line in logs.output))
        self.assertTrue(any("Traceback" in line for line in logs.output))
        self.assertEqual(
            post.calls, [("CTEST", "1.000001", "The bridge lost contact with OpenCode while running this request.")]
        )

    def test_unexpected_queue_error_is_logged_traced_and_reported_in_the_thread(self):
        client = FakeClient()

        def explode(text, operation_id, metadata):
            raise RuntimeError("connection refused")

        client.queue = explode
        state = FakeState(Decision("queue", "1.000001", False, operation_id="op-queue"))
        post = FakePost()
        bridge = self.bridge(state, client, post)
        with self.assertLogs("bridge.service", level="ERROR") as logs:
            bridge.handle(owner_body("<@USELF> run", thread_ts="1.000001"))
        self.assertTrue(any("connection refused" in line for line in logs.output))
        self.assertEqual(post.calls, [("CTEST", "1.000001", "The bridge could not queue this message to OpenCode.")])


class SyslogTests(unittest.TestCase):
    def test_syslog_handler_attaches_error_only_stream(self):
        with TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
            destination = str(Path(directory) / "log")
            receiver.bind(destination)
            receiver.settimeout(2)
            handler = self.handler(destination)
            self.logger.error("boom while talking to opencode")
            self.logger.info("routine chatter")
            payload = receiver.recv(4096)
        self.assertEqual(handler.level, logging.ERROR)
        self.assertIn(b"boom while talking to opencode", payload)
        self.assertNotIn(b"routine chatter", payload)

    def test_syslog_handler_formats_syslog_lines(self):
        with TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
            destination = str(Path(directory) / "log")
            receiver.bind(destination)
            receiver.settimeout(2)
            self.handler(destination)
            self.logger.error("bridge cycle failed")
            payload = receiver.recv(4096)
        self.assertTrue(payload.startswith(b"<27>"))
        self.assertIn(b"slack-bridge[", payload)
        self.assertIn(b"ERROR test.syslog: bridge cycle failed", payload)

    def test_uncaught_exceptions_reach_the_error_log(self):
        from app import _log_uncaught

        with self.assertLogs("slack_bridge", level="ERROR") as logs:
            try:
                raise RuntimeError("thread died")
            except RuntimeError:
                _log_uncaught(*sys.exc_info())
        self.assertTrue(any("thread died" in line for line in logs.output))
        self.assertTrue(any("Traceback" in line for line in logs.output))

    def test_missing_syslog_socket_falls_back_to_no_handler(self):
        from app import _syslog_handler

        logger = logging.getLogger("test.syslog.broken")
        self.assertIsNone(_syslog_handler(logger, path="/nonexistent/syslog.sock"))
        self.assertEqual(logger.handlers, [])

    logger = logging.getLogger("test.syslog")

    def setUp(self):
        self.logger.setLevel(logging.DEBUG)
        self.logger.addHandler(logging.NullHandler())
        self.addCleanup(self.logger.setLevel, logging.NOTSET)

    def handler(self, destination):
        from app import _syslog_handler

        handler = _syslog_handler(self.logger, path=destination)
        self.addCleanup(handler.close)
        self.addCleanup(self.logger.removeHandler, handler)
        return handler


class FakeWebClient:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.retry_handlers = kwargs["retry_handlers"]
        self.posts = []

    def chat_postMessage(self, **kwargs):
        self.posts.append(kwargs)


class AppWiringTests(unittest.TestCase):
    def test_create_app_registers_message_and_mention_listeners(self):
        bridge = RecordingBridge()
        app = create_app(lambda app: bridge, app_factory=FakeApp, client_factory=lambda token: object())
        self.assertEqual(len(app.listeners), 3)
        for listener in app.listeners:
            listener({"type": "event_callback"}, None)
        self.assertEqual(bridge.handled, [{"type": "event_callback"}] * 3)

    def test_create_app_injects_one_client_for_the_app_and_posting(self):
        client = object()
        bridge = RecordingBridge()
        app = create_app(lambda app: bridge, app_factory=FakeApp, client_factory=lambda token: client)
        self.assertIs(app.client, client)

    def test_created_client_disables_retries_and_posts_once(self):
        module = ModuleType("slack_sdk")
        module.WebClient = FakeWebClient
        with patch.dict(sys.modules, {"slack_sdk": module}):
            client = _slack_web_client("placeholder")
        self.assertEqual(client.kwargs["token"], "placeholder")
        self.assertEqual(client.retry_handlers, [])
        slack_post_reply(client)("CTEST", "1.000001", "hello")
        self.assertEqual(len(client.posts), 1)

    def test_slack_post_disables_expansion_and_unfurls(self):
        client = FakeSlackClient()
        slack_post_reply(client)("CTEST", "1.000001", "hello")
        self.assertEqual(
            client.posts,
            [
                {
                    "channel": "CTEST",
                    "thread_ts": "1.000001",
                    "text": "hello",
                    "unfurl_links": False,
                    "unfurl_media": False,
                    "link_names": False,
                }
            ],
        )
