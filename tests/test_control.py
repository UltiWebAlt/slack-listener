import json
import os
import socket
import stat
import unittest
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from app import build_app, main, queue_codex
from bridge.control import ControlError, serve_control
from bridge.state import Decision


class FakeBridge:
    def __init__(self, *decisions):
        self.calls = []
        self._decisions = list(decisions)

    def continue_thread(self, root_ts):
        self.calls.append(root_ts)
        if not self._decisions:
            raise AssertionError("unexpected continue_thread call")
        decision = self._decisions.pop(0)
        if isinstance(decision, Exception):
            raise decision
        return decision


def exchange(socket_path, payload, timeout=3.0):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        client.connect(str(socket_path))
        client.sendall(payload)
        client.shutdown(socket.SHUT_WR)
        chunks = []
        while True:
            chunk = client.recv(4096)
            if not chunk:
                break
            chunks.append(chunk)
        return json.loads(b"".join(chunks))


class ControlServerTests(unittest.TestCase):
    def serve(self, bridge, socket_path=None):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = socket_path or Path(directory.name) / "private" / "control.sock"
        return path, serve_control(path, bridge)

    def test_no_requested_thread_passes_none(self):
        bridge = FakeBridge(Decision("run", "1.000001", True, operation_id="op"))
        path, server = self.serve(bridge)
        with server:
            response = exchange(path, b'{"thread_ts": null}')
        self.assertEqual(bridge.calls, [None])
        self.assertEqual(response, {"kind": "run", "root_ts": "1.000001", "choices": []})

    def test_explicit_root_is_forwarded_for_bridge_revalidation(self):
        bridge = FakeBridge(Decision("none", "2.000001"))
        path, server = self.serve(bridge)
        with server:
            response = exchange(path, b'{"thread_ts": "2.000001"}')
        self.assertEqual(bridge.calls, ["2.000001"])
        self.assertEqual(response, {"kind": "none", "root_ts": "2.000001", "choices": []})

    def test_multiple_choices_are_returned_with_exact_thread_ids(self):
        bridge = FakeBridge(Decision("choose", choices=("2.000001", "1.000001")))
        path, server = self.serve(bridge)
        with server:
            response = exchange(path, b'{"thread_ts": null}')
        self.assertEqual(bridge.calls, [None])
        self.assertEqual(response, {"kind": "choose", "root_ts": None, "choices": ["2.000001", "1.000001"]})

    def test_invalid_requests_do_nothing_and_return_an_error_kind(self):
        payloads = (
            b"",
            b"not json",
            b"[]",
            b"{}",
            b'{"thread_ts": 1}',
            b'{"thread_ts": true}',
            b'{"thread_ts": ["1.000001"]}',
            b'{"thread_ts": {}}',
            b'{"thread_ts": "not-a-slack-ts"}',
            b'{"thread_ts": null, "extra": true}',
            b'{"thread_ts": null, "thread_ts": "1.000001"}',
            b'{"thread_ts": "' + b"1" * 5000 + b'"}',
            b"\xff",
        )
        bridge = FakeBridge(Decision("run", "1.000001"))
        path, server = self.serve(bridge)
        with server:
            for payload in payloads:
                with self.subTest(payload=payload[:40]):
                    response = exchange(path, payload)
                    self.assertEqual(response, {"kind": "error", "root_ts": None, "choices": []})
                    self.assertEqual(bridge.calls, [])
            response = exchange(path, b'{"thread_ts": null}')
        self.assertEqual(response["kind"], "run")
        self.assertEqual(bridge.calls, [None])

    def test_idle_client_times_out_without_calling_the_bridge(self):
        bridge = FakeBridge(Decision("none"))
        path, server = self.serve(bridge)
        with (
            server,
            patch("bridge.control.READ_TIMEOUT_SECONDS", 0.05),
            socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client,
        ):
            client.settimeout(2.0)
            client.connect(str(path))
            response = json.loads(client.recv(4096))
        self.assertEqual(response, {"kind": "error", "root_ts": None, "choices": []})
        self.assertEqual(bridge.calls, [])

    def test_oversized_choice_list_is_rejected_without_unbounded_output(self):
        bridge = FakeBridge(Decision("choose", choices=tuple(f"{index}.000001" for index in range(500))))
        path, server = self.serve(bridge)
        with server:
            response = exchange(path, b'{"thread_ts": null}')
            self.assertEqual(response, {"kind": "error", "root_ts": None, "choices": []})
            bridge._decisions.append(Decision("none"))
            response = exchange(path, b'{"thread_ts": null}')
        self.assertEqual(response["kind"], "none")

    def test_socket_and_created_parent_are_owner_only(self):
        bridge = FakeBridge(Decision("none"))
        path, server = self.serve(bridge)
        with server:
            parent = path.parent.stat()
            socket_info = path.stat()
            self.assertEqual(stat.S_IMODE(parent.st_mode), 0o700)
            self.assertEqual(parent.st_uid, os.geteuid())
            self.assertEqual(stat.S_IMODE(socket_info.st_mode), 0o600)
            self.assertTrue(stat.S_ISSOCK(socket_info.st_mode))
        self.assertFalse(path.exists())

    def test_existing_regular_file_is_not_replaced(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "control.sock"
        path.write_text("not a socket")
        with self.assertRaises(ControlError), serve_control(path, FakeBridge(Decision("none"))):
            pass
        self.assertEqual(path.read_text(), "not a socket")

    def test_owner_socket_is_replaced_and_cleaned_up(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "control.sock"
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(path))
        stale.close()
        bridge = FakeBridge(Decision("none"))
        with serve_control(path, bridge):
            self.assertEqual(exchange(path, b'{"thread_ts": null}')["kind"], "none")
        self.assertFalse(path.exists())

    def test_active_owner_socket_is_not_stolen(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "control.sock"
        active = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(active.close)
        active.bind(str(path))
        active.listen(1)
        with self.assertRaises(ControlError), serve_control(path, FakeBridge(Decision("none"))):
            pass

    def test_bridge_failure_is_contained_and_server_keeps_serving(self):
        bridge = FakeBridge(RuntimeError("ambiguous run"), Decision("none"))
        path, server = self.serve(bridge)
        with server:
            self.assertEqual(exchange(path, b'{"thread_ts": null}')["kind"], "error")
            self.assertEqual(exchange(path, b'{"thread_ts": null}')["kind"], "none")
        self.assertEqual(bridge.calls, [None, None])

    def test_socket_is_removed_when_the_context_exits_with_an_error(self):
        bridge = FakeBridge(Decision("none"))
        path, server = self.serve(bridge)
        with self.assertRaises(RuntimeError), server:
            raise RuntimeError("shutdown")
        self.assertFalse(path.exists())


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
        self.started = False

    def handle(self, body):
        self.handled.append(body)

    def start(self):
        self.started = True

    def stop(self):
        self.started = False

    def continue_thread(self, root_ts):
        return Decision("none")


class ControlWiringTests(unittest.TestCase):
    def test_queue_codex_uses_absolute_configured_command_as_argv(self):
        with (
            patch.dict(os.environ, {"CODEX_RELAY_COMMAND": "/opt/codex/bin/codex"}),
            patch("app.os.access", return_value=True),
            patch("app.subprocess.run", return_value=SimpleNamespace(returncode=0, stdout="queued", stderr="")) as run,
        ):
            self.assertTrue(queue_codex("thread-1", "resume this"))
        run.assert_called_once_with(
            ["/opt/codex/bin/codex", "queue", "--thread", "thread-1", "--message", "resume this", "--resume"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )

    def test_queue_codex_rejects_non_absolute_configured_command(self):
        with patch.dict(os.environ, {"CODEX_RELAY_COMMAND": "codex"}), patch("app.subprocess.run") as run:
            self.assertFalse(queue_codex("thread-1", "resume this"))
        run.assert_not_called()

    def test_build_app_returns_the_bridge_the_slack_listener_uses(self):
        bridge = RecordingBridge()
        app, captured = build_app(
            object(),
            app_factory=FakeApp,
            client_factory=lambda token: object(),
            bridge_builder=lambda app, config: bridge,
        )
        self.assertIs(captured, bridge)
        app.listeners[0]({"type": "event_callback"}, None)
        self.assertEqual(bridge.handled, [{"type": "event_callback"}])

    def test_main_starts_the_control_server_with_the_listener_bridge(self):
        bridge = RecordingBridge()
        app = FakeApp()
        app.listeners.append(lambda body, logger: bridge.handle(body))
        bridge.ping = lambda: None
        served = []
        started = []

        class FakeHandler:
            def __init__(self, app, token):
                self.app = app
                self.token = token

            def start(self):
                started.append(True)

        @contextmanager
        def fake_serve(path, served_bridge):
            served.append((path, served_bridge))
            yield

        with (
            patch("app.build_app", return_value=(app, bridge)),
            patch("app.serve_control", fake_serve),
            patch("app._socket_mode_handler", return_value=FakeHandler),
            patch(
                "app.load_config", return_value=SimpleNamespace(control_socket=Path("control.sock"), session_id="ses_test")
            ),
            patch.dict(os.environ, {"SLACK_APP_TOKEN": "placeholder"}),
        ):
            main()
        self.assertEqual(served, [(Path("control.sock"), bridge)])
        self.assertEqual(started, [True])
        app.listeners[0]({"type": "event_callback"}, None)
        self.assertEqual(bridge.handled, [{"type": "event_callback"}])
