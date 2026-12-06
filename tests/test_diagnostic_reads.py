import json
import socket
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar
from unittest.mock import patch

from bridge import diagnostic_reads
from bridge.diagnostic_reads import DiagnosticReadError, DiagnosticReads


class FixtureServer(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    request_records: ClassVar[list] = []
    response_body = b"{}"
    response_status = 200
    response_headers: ClassVar[dict] = {}
    response_delay = 0.0
    chunked = False


class FixtureHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.request_records.append(
            (self.command, self.path, self.headers.get("Authorization"), self.headers.get("Accept"))
        )
        self.send_response(self.server.response_status)
        self.send_header("Content-Type", self.server.response_headers.get("Content-Type", "application/json"))
        for name, value in self.server.response_headers.items():
            if name.lower() not in {"content-type", "transfer-encoding", "x-fixture-truncate"}:
                self.send_header(name, value)
        body = self.server.response_body
        if self.server.chunked:
            self.send_header("Transfer-Encoding", "chunked")
        elif "Content-Length" not in self.server.response_headers:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.server.chunked:
            for offset in range(0, len(body), 8192):
                chunk = body[offset : offset + 8192]
                self.wfile.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
            self.wfile.write(b"0\r\n\r\n")
        elif self.server.response_headers.get("X-Fixture-Truncate"):
            self.wfile.write(body[:1])
        elif self.server.response_delay:
            try:
                for byte in body:
                    self.wfile.write(bytes((byte,)))
                    self.wfile.flush()
                    time.sleep(self.server.response_delay)
            except OSError:
                pass
        else:
            self.wfile.write(body)

    def log_message(self, _format, *_args):
        pass


@contextmanager
def fixture_server(body, *, status=200, headers=None, delay=0.0, chunked=False):
    server = FixtureServer(("127.0.0.1", 0), FixtureHandler)
    server.request_records = []
    server.response_body = body if isinstance(body, bytes) else json.dumps(body).encode()
    server.response_status = status
    server.response_headers = headers or {}
    server.response_delay = delay
    server.chunked = chunked
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


class DiagnosticReadsTests(unittest.TestCase):
    def reads(self, server, *, lens_token="lens-test-token", litellm_token="litellm-test-token"):
        def connect(_port, deadline):
            remaining = max(0.01, min(2.0, deadline - time.monotonic()))
            return socket.create_connection(("127.0.0.1", server.server_port), timeout=remaining)

        patcher = patch("bridge.diagnostic_reads._connect_local", side_effect=connect)
        patcher.start()
        self.addCleanup(patcher.stop)
        return DiagnosticReads(lens_token, litellm_token)

    def test_lens_trace_summary_uses_fixed_route_and_returns_only_span_count(self):
        body = {
            "summary": {"span_count": 7, "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"},
            "agents": ["untrusted"],
            "spans": [{"secret": "untrusted"}],
        }
        with fixture_server(body) as server:
            reads = self.reads(server)
            result = reads.lens_span_count("4BF92F3577B34DA6A3CE929D0E0E4736", deadline=time.time() + 10)

        self.assertEqual(result, 7)
        self.assertEqual(
            server.request_records,
            [
                (
                    "GET",
                    "/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736",
                    "Bearer lens-test-token",
                    "application/json",
                )
            ],
        )

    def test_litellm_lists_only_count_and_does_not_return_untrusted_ids(self):
        with fixture_server({"data": [{"id": "model-a"}, {"id": "model-b", "secret": "hidden"}]}) as server:
            reads = self.reads(server)
            result = reads.litellm_model_count(deadline=time.time() + 10)

        self.assertEqual(result, 2)
        self.assertEqual(
            server.request_records,
            [("GET", "/v1/models", "Bearer litellm-test-token", "application/json")],
        )

    def test_invalid_trace_ids_fail_before_network_access(self):
        with patch("bridge.diagnostic_reads._connect_local") as connect:
            reads = DiagnosticReads("lens-token", "litellm-token")
            for trace_id in ("", "xyz", "../v1/models", "4bf92f3577b34da6a3ce929d0e0e4736\n"):
                with self.subTest(trace_id=trace_id), self.assertRaises(DiagnosticReadError):
                    reads.lens_span_count(trace_id, deadline=time.time() + 10)
            connect.assert_not_called()

    def test_redirect_is_rejected_without_following_it(self):
        with fixture_server({}, status=302, headers={"Location": "http://example.test/steal-token"}) as server:
            reads = self.reads(server)
            with self.assertRaisesRegex(DiagnosticReadError, "HTTP 302"):
                reads.litellm_model_count(deadline=time.time() + 10)
        self.assertEqual(len(server.request_records), 1)

    def test_oversized_response_is_rejected_from_content_length(self):
        with fixture_server(b"", headers={"Content-Length": str(256 * 1024 + 1)}) as server:
            reads = self.reads(server)
            with self.assertRaisesRegex(DiagnosticReadError, "size limit"):
                reads.litellm_model_count(deadline=time.time() + 10)

    def test_oversized_chunked_response_is_bounded(self):
        with fixture_server(b" " * (256 * 1024 + 1), chunked=True) as server:
            reads = self.reads(server)
            with self.assertRaisesRegex(DiagnosticReadError, "size limit"):
                reads.litellm_model_count(deadline=time.time() + 10)

    def test_truncated_http_body_is_rejected(self):
        with fixture_server(b'{"data":[]}', headers={"Content-Length": "10", "X-Fixture-Truncate": "true"}) as server:
            reads = self.reads(server)
            with self.assertRaisesRegex(DiagnosticReadError, "truncated"):
                reads.litellm_model_count(deadline=time.time() + 10)

    def test_trickled_response_obeys_total_wall_clock_deadline(self):
        body = json.dumps({"data": []})
        started = time.monotonic()
        with fixture_server(body, delay=0.04) as server:
            reads = self.reads(server)
            with (
                patch.object(diagnostic_reads, "_MAX_REQUEST_SECONDS", 0.15),
                self.assertRaisesRegex(DiagnosticReadError, "deadline"),
            ):
                reads.litellm_model_count(deadline=time.time() + 10)
        self.assertLess(time.monotonic() - started, 1)

    def test_deadline_expiry_fails_before_network_access(self):
        with patch("bridge.diagnostic_reads._connect_local") as connect:
            reads = DiagnosticReads("lens-token", "litellm-token")
            with self.assertRaisesRegex(DiagnosticReadError, "deadline"):
                reads.litellm_model_count(deadline=0)
            connect.assert_not_called()

    def test_absent_credentials_are_independently_rejected_before_network(self):
        with patch("bridge.diagnostic_reads._connect_local") as connect:
            reads = DiagnosticReads(None, "litellm-token")
            with self.assertRaisesRegex(DiagnosticReadError, "Lens diagnostic credential"):
                reads.lens_span_count("4bf92f3577b34da6a3ce929d0e0e4736", deadline=time.time() + 10)
            connect.assert_not_called()
        with fixture_server({"data": []}) as server:
            reads = self.reads(server, lens_token=None)
            self.assertEqual(reads.litellm_model_count(deadline=time.time() + 10), 0)

    def test_invalid_summaries_and_model_lists_are_rejected(self):
        cases = (
            ("lens", {"summary": {"span_count": True}}),
            ("lens", {"summary": {"span_count": -1}}),
            ("lens", {"summary": {"span_count": "7"}}),
            ("litellm", {"data": [{"id": "ok"}, {"id": 12}]}),
            ("litellm", {"data": "not-a-list"}),
        )
        for kind, body in cases:
            with self.subTest(body=body), fixture_server(body) as server:
                reads = self.reads(server)
                with self.assertRaises(DiagnosticReadError):
                    if kind == "lens":
                        reads.lens_span_count("4bf92f3577b34da6a3ce929d0e0e4736", deadline=time.time() + 10)
                    else:
                        reads.litellm_model_count(deadline=time.time() + 10)

    def test_lens_requires_the_requested_trace_id(self):
        for summary in ({"span_count": 7}, {"span_count": 7, "trace_id": "0" * 32}):
            with self.subTest(summary=summary), fixture_server({"summary": summary}) as server:
                reads = self.reads(server)
                with self.assertRaisesRegex(DiagnosticReadError, "trace ID does not match"):
                    reads.lens_span_count("4bf92f3577b34da6a3ce929d0e0e4736", deadline=time.time() + 10)

    def test_deep_json_is_rejected_without_leaking_parser_errors(self):
        with fixture_server({"data": []}) as server:
            reads = self.reads(server)
            with (
                patch("bridge.diagnostic_reads.json.loads", side_effect=RecursionError),
                self.assertRaisesRegex(DiagnosticReadError, "invalid JSON"),
            ):
                reads.litellm_model_count(deadline=time.time() + 10)

    def test_errors_never_include_credentials_or_response_body(self):
        with fixture_server(b"private-lens-test-token", status=401) as server:
            reads = self.reads(server)
            with self.assertRaises(DiagnosticReadError) as captured:
                reads.lens_span_count("4bf92f3577b34da6a3ce929d0e0e4736", deadline=time.time() + 10)
        self.assertNotIn("private-lens-test-token", str(captured.exception))
        self.assertNotIn("lens-test-token", str(captured.exception))
        self.assertEqual(len(server.request_records), 1)

    def test_json_parse_failure_discards_exception_with_response_body(self):
        with fixture_server(b'{"secret": "litellm-test-token"') as server:
            reads = self.reads(server)
            with self.assertRaisesRegex(DiagnosticReadError, "invalid JSON") as captured:
                reads.litellm_model_count(deadline=time.time() + 10)
        self.assertIsNone(captured.exception.__context__)
        self.assertEqual(len(server.request_records), 1)

    def test_invalid_credentials_are_rejected(self):
        for value in ("lens\r\nInjected: true", "token with spaces", "token\x7f"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                DiagnosticReads(value, "litellm-token")


if __name__ == "__main__":
    unittest.main()
