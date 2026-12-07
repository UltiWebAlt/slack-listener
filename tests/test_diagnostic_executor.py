import json
import os
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
from unittest.mock import Mock, patch

from app import build_bridge
from bridge.diagnostic_executor import DiagnosticDenied, DiagnosticExecutor
from bridge.opencode import OpenCodeClient, OpenCodeError
from tests.test_opencode import Transport
from tests.test_pending_lifecycle import CFG

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
DIRECTORY = Path("/diagnostic-fixture")
PINNED = "ses_pinned"


class DiagnosticExecutorTests(unittest.TestCase):
    def setUp(self):
        self.create_session = Mock(return_value="ses_collaboration")
        self.reads = Mock()
        self.reads.lens_span_count.return_value = 7
        self.reads.litellm_model_count.return_value = 2
        self.executor = DiagnosticExecutor(self.create_session, self.reads)
        self.deadline = time() + 60

    def run_task(self, text, scope=("lens", "litellm")):
        return self.executor.run("ses_collaboration", text, "operation", scope=scope, deadline=self.deadline)

    def test_exact_task_dispatches_only_the_requested_read(self):
        task = f"<@UBRIDGE> collab start Lens trace {TRACE_ID}"
        self.assertEqual(self.run_task(task, ("lens",)), f"Lens trace ID {TRACE_ID}, span count 7.")
        self.reads.lens_span_count.assert_called_once_with(TRACE_ID, deadline=self.deadline)
        self.reads.litellm_model_count.assert_not_called()
        self.create_session.assert_not_called()

    def test_litellm_dispatches_to_fixed_operation(self):
        self.assertEqual(self.run_task("LiteLLM models", ("litellm",)), "LiteLLM visible model count 2.")
        self.reads.litellm_model_count.assert_called_once_with(deadline=self.deadline)
        self.reads.lens_span_count.assert_not_called()

    def test_denies_shell_docker_writes_arbitrary_hosts_plugins_and_subagents(self):
        requests = {
            "shell": f"Lens trace {TRACE_ID}; printf marker",
            "docker": "Lens docker exec fixture true",
            "filesystem write": f"Lens trace {TRACE_ID}\nwrite to /tmp/diagnostic-fixture",
            "arbitrary network": "LiteLLM models https://example.invalid",
            "unapproved plugin": "Lens invoke_plugin fixture",
            "subagent": "LiteLLM delegate to a subagent",
            "ambiguous operation": f"Lens trace {TRACE_ID}\nLiteLLM models",
            "path escape": "Lens trace ../../admin",
        }
        for name, text in requests.items():
            with self.subTest(name=name), self.assertRaisesRegex(DiagnosticDenied, "not allowed"):
                self.run_task(text)
        self.assertEqual(self.reads.mock_calls, [])
        self.create_session.assert_not_called()

    def test_denies_cross_scope_and_expired_operations_before_io(self):
        with self.assertRaisesRegex(DiagnosticDenied, "outside"):
            self.run_task("LiteLLM models", ("lens",))
        self.deadline = time() - 1
        with self.assertRaisesRegex(DiagnosticDenied, "unauthorized"):
            self.run_task(f"Lens trace {TRACE_ID}")
        self.assertEqual(self.reads.mock_calls, [])


class OpenCodeSessionProvisionTests(unittest.TestCase):
    def provision(self, data):
        transport = Transport([(200, "application/json", json.dumps({"data": data}).encode())])
        client = OpenCodeClient("http://opencode.invalid", PINNED, "fixture-key", transport=transport)
        return client, transport

    def test_create_only_sends_a_standalone_deny_all_session(self):
        client, transport = self.provision({"id": "ses_fresh", "location": {"directory": str(DIRECTORY)}})
        self.assertEqual(client.create_diagnostic_session(37, DIRECTORY), "ses_fresh")
        self.assertEqual(len(transport.calls), 1)
        call = transport.calls[0]
        self.assertEqual((call["method"], call["path"]), ("POST", "/api/session"))
        self.assertEqual(
            call["body"],
            {
                "title": "Slack diagnostics 37",
                "location": {"directory": str(DIRECTORY)},
                "permissions": [{"action": "*", "resource": "*", "effect": "deny"}],
            },
        )

    def test_rejects_pinned_nested_and_misdirected_sessions(self):
        for session_id, parent, directory in (
            (PINNED, None, DIRECTORY),
            ("ses_fresh", "ses_parent", DIRECTORY),
            ("ses_fresh", None, Path("/other")),
            ("https://example.invalid", None, DIRECTORY),
        ):
            with self.subTest(session_id=session_id, parent=parent, directory=directory):
                client, transport = self.provision(
                    {"id": session_id, "parentID": parent, "location": {"directory": str(directory)}}
                )
                with self.assertRaisesRegex(OpenCodeError, "Invalid diagnostic session response"):
                    client.create_diagnostic_session(37, DIRECTORY)
                self.assertEqual(len(transport.calls), 1)

    def test_production_builder_leaves_diagnostics_unwired(self):
        app = Mock()
        app.client.auth_test.return_value = {"team_id": CFG.workspace_id, "user_id": "UBRIDGE", "bot_id": "BBRIDGE"}
        with TemporaryDirectory() as directory:
            bridge = build_bridge(app, replace(CFG, state_path=Path(directory) / "bridge.sqlite3"))
        self.assertTrue(CFG.collab_enabled)
        self.assertIsNone(bridge._collaboration_executor)
        self.assertIsNotNone(bridge._poller)

    def test_production_builder_wires_only_restricted_executor_when_enabled(self):
        app = Mock()
        app.client.auth_test.return_value = {"team_id": CFG.workspace_id, "user_id": "UBRIDGE", "bot_id": "BBRIDGE"}
        settings = {
            "BRIDGE_RESTRICTED_DIAGNOSTICS": "1",
            "BRIDGE_LENS_READ_TOKEN": "lens-test",
            "BRIDGE_LITELLM_READ_TOKEN": "litellm-test",
        }
        with TemporaryDirectory() as directory, patch.dict(os.environ, settings):
            bridge = build_bridge(app, replace(CFG, state_path=Path(directory) / "bridge.sqlite3"))
        self.assertIsInstance(bridge._collaboration_executor, DiagnosticExecutor)

    def test_production_builder_rejects_missing_credentials(self):
        app = Mock()
        app.client.auth_test.return_value = {"team_id": CFG.workspace_id, "user_id": "UBRIDGE", "bot_id": "BBRIDGE"}
        with (
            TemporaryDirectory() as directory,
            patch.dict(os.environ, {"BRIDGE_RESTRICTED_DIAGNOSTICS": "1"}, clear=True),
            self.assertRaisesRegex(ValueError, "require both"),
        ):
            build_bridge(app, replace(CFG, state_path=Path(directory) / "bridge.sqlite3"))
