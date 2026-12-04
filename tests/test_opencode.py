import json
import socket
import unittest
from base64 import b64decode
from unittest.mock import MagicMock, patch

from bridge.opencode import OpenCodeClient

SESSION = "ses_bridge"
SYNTHETIC = f"/api/session/{SESSION}/synthetic"
WAIT = f"/api/experimental/session/{SESSION}/wait"
LOG = f"/api/experimental/session/{SESSION}/log"
OPERATION = "event-one"
INBOX_ID = "msg_event-one"


def durable(seq, kind, session=SESSION, aggregate=SESSION, **fields):
    item = {
        "id": f"evt_{seq}",
        "created": 0,
        "type": f"session.{kind}",
        "durable": {"seq": seq, "aggregateID": aggregate, "version": 1},
        "data": {"sessionID": session, **fields},
    }
    if aggregate is None:
        del item["durable"]["aggregateID"]
    return item


def delivered(seq, inbox_id=INBOX_ID, **fields):
    return durable(seq, "inbox.delivered", inboxID=inbox_id, **fields)


def text(seq, value="A correlated reply", session=SESSION, ordinal=0, **fields):
    return durable(seq, "text.ended", session, assistantMessageID="msg_reply", ordinal=ordinal, text=value, **fields)


def sse(*events):
    return b"".join(b"event: message\r\ndata: " + json.dumps(item).encode() + b"\r\n\r\n" for item in events)


class Response:
    def __init__(self, status, content_type, body):
        self.status = status
        self.content_type = content_type
        self.body = body

    def stream(self):
        yield self.body


class Transport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, path, body, headers, stream):
        self.calls.append({"method": method, "path": path, "body": body, "headers": headers, "stream": stream})
        status, content_type, body = self.responses.pop(0)
        return Response(status, content_type, body)


ACCEPTED = (200, "application/json", b"{}")
IDLE = (204, "application/json", b"")
PROOF = (delivered(1), durable(2, "execution.started"), text(3), durable(4, "execution.succeeded"))


def log(*events):
    return 200, "text/event-stream", sse(*events)


def backlog(seq):
    return durable(seq, "inbox.enqueued", inboxID="msg_backlog")


class OpenCodeClientTests(unittest.TestCase):
    def make(self, responses):
        self.transport = Transport(responses)
        return OpenCodeClient("http://bridge.invalid", SESSION, None, transport=self.transport)

    def test_queue_is_silent_and_idempotent(self):
        client = self.make([ACCEPTED, ACCEPTED])
        for _ in range(2):
            self.assertIsNone(client.queue("inbox text", OPERATION, {"thread": "root"}))
        self.assertEqual(len(self.transport.calls), 2)
        for call in self.transport.calls:
            self.assertEqual((call["method"], call["path"], call["stream"]), ("POST", SYNTHETIC, False))
            self.assertEqual(
                call["body"],
                {"id": INBOX_ID, "text": "inbox text", "metadata": {"thread": "root"}, "delivery": "queue", "resume": False},
            )

    def test_run_follows_from_the_pre_submit_watermark(self):
        client = self.make(
            [
                log(backlog(8)),
                ACCEPTED,
                IDLE,
                log(delivered(9), durable(10, "execution.started"), text(11), durable(12, "execution.succeeded")),
            ]
        )
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")
        self.assertEqual(
            [call["path"] for call in self.transport.calls],
            [LOG + "?follow=false", SYNTHETIC, WAIT, LOG + "?after=8&follow=false"],
        )
        self.assertTrue(self.transport.calls[1]["body"]["resume"])

    def test_http_request_construction(self):
        connection = MagicMock()
        connection.getresponse.return_value.__enter__.return_value.status = 200
        with patch("bridge.opencode.HTTPConnection", return_value=connection) as factory:
            client = OpenCodeClient("http://bridge.invalid:8000/prefix", "ses_test/slash", "fixture-only")
            client.queue("note", OPERATION, {})
        self.assertEqual(factory.call_args.args, ("bridge.invalid", 8000))
        method, path = connection.request.call_args.args
        self.assertEqual((method, path), ("POST", "/prefix/api/session/ses_test%2Fslash/synthetic"))
        kwargs = connection.request.call_args.kwargs
        self.assertEqual(json.loads(kwargs["body"])["id"], INBOX_ID)
        self.assertEqual(kwargs["headers"]["Content-Type"], "application/json")
        self.assertTrue(b64decode(kwargs["headers"]["Authorization"].split()[1]) == b"opencode:fixture-only")

    def test_http_and_stream_errors_fail_closed(self):
        error = (503, "text/plain", b"")
        for responses in (
            [error],
            [log(), error],
            [log(), ACCEPTED, error],
            [log(), ACCEPTED, IDLE, error],
            [log(), ACCEPTED, IDLE, ACCEPTED],
            [log(), ACCEPTED, IDLE, (200, "text/event-stream", b"data: broken\n\n")],
            [log(), ACCEPTED, IDLE, (200, "text/event-stream", sse(*PROOF)[:-2])],
        ):
            with self.subTest(length=len(responses)):
                client = self.make(responses)
                self.assertIsNone(client.run("wake", OPERATION, {}))
                self.assertEqual(len(self.transport.calls), len(responses))

    def test_preexisting_input_is_allowed_only_before_the_target(self):
        for before, expected in ((True, "A correlated reply"), (False, None)):
            with self.subTest(before=before):
                deliveries = (
                    (delivered(2, "msg_backlog"), delivered(3)) if before else (delivered(2), delivered(3, "msg_backlog"))
                )
                client = self.make(
                    [
                        log(backlog(1)),
                        ACCEPTED,
                        IDLE,
                        log(*deliveries, durable(4, "execution.started"), text(5), durable(6, "execution.succeeded")),
                    ]
                )
                self.assertEqual(client.run("wake", OPERATION, {}), expected)

    def test_execution_markers_must_be_unique_and_in_order_through_close(self):
        delivery, start, reply, success = PROOF
        for case, events in {
            "missing start": (delivery, reply, success),
            "early start": (durable(1, "execution.started"), delivered(2), reply, success),
            "early completion": (
                durable(1, "execution.succeeded"),
                delivered(2),
                durable(3, "execution.started"),
                text(4),
                durable(5, "execution.succeeded"),
            ),
            "text before start": (delivery, text(2), durable(3, "execution.started"), success),
            "extra start between text and success": (
                delivery,
                start,
                reply,
                durable(4, "execution.started"),
                durable(5, "execution.succeeded"),
            ),
            "failure between text and success": (
                delivery,
                start,
                reply,
                durable(4, "execution.failed"),
                durable(5, "execution.succeeded"),
            ),
            "interruption between text and success": (
                delivery,
                start,
                reply,
                durable(4, "execution.interrupted"),
                durable(5, "execution.succeeded"),
            ),
            **{
                f"late {kind}": (*PROOF, durable(5, f"execution.{kind}"))
                for kind in ("started", "succeeded", "failed", "interrupted")
            },
        }.items():
            with self.subTest(case=case):
                client = self.make([log(), ACCEPTED, IDLE, log(*events)])
                self.assertIsNone(client.run("wake", OPERATION, {}))
                self.assertEqual(len(self.transport.calls), 4)

    def test_durable_identity_is_required_in_both_reads(self):
        for phase in ("snapshot", "follow"):
            for field, value in (("aggregateID", "ses_other"), ("aggregateID", None), ("seq", None), ("seq", True)):
                with self.subTest(phase=phase, field=field, value=value):
                    event = backlog(1) if phase == "snapshot" else delivered(1)
                    if value is None:
                        del event["durable"][field]
                    else:
                        event["durable"][field] = value
                    responses = (
                        [log(event), ACCEPTED, IDLE, log(*PROOF)]
                        if phase == "snapshot"
                        else [log(), ACCEPTED, IDLE, log(event, *PROOF[1:])]
                    )
                    client = self.make(responses)
                    self.assertIsNone(client.run("wake", OPERATION, {}))
                    self.assertEqual(len(self.transport.calls), 1 if phase == "snapshot" else 4)

    def test_duplicate_sequences_are_rejected_in_both_reads(self):
        for responses in (
            [log(backlog(1), backlog(1))],
            [log(), ACCEPTED, IDLE, log(PROOF[0], *PROOF, durable(5, "execution.succeeded"))],
        ):
            with self.subTest(phases=len(responses)):
                client = self.make(responses)
                self.assertIsNone(client.run("wake", OPERATION, {}))
                self.assertEqual(len(self.transport.calls), len(responses))

    def test_url_parse_failures_are_sanitized(self):
        for url in (
            "http://[broken",
            "http://bridge.invalid:fixture",
            "http://bridge.invalid:65536",
            "http://bridge.invalid:0",
        ):
            with self.assertRaisesRegex(ValueError, "^OpenCode requires an HTTP\\(S\\) base URL"):
                OpenCodeClient(url, SESSION, None)

    def test_deadline_covers_transport_headers_and_each_stream_read(self):
        for phase in ("snapshot headers", "follow body", "wait headers"):
            with self.subTest(phase=phase):
                self.check_deadline_phase(phase)

    def check_deadline_phase(self, phase):
        now = 0.0
        transport = Transport([log(), ACCEPTED, IDLE, log(*PROOF)])

        def delayed_transport(method, path, body, headers, stream):
            nonlocal now
            response = transport(method, path, body, headers, stream)
            if (phase == "snapshot headers" and path == LOG + "?follow=false") or (phase == "wait headers" and path == WAIT):
                now = 31.0
            if phase == "follow body" and path == LOG + "?after=0&follow=false":

                def chunks():
                    nonlocal now
                    yield response.body
                    now = 31.0

                response.stream = chunks
            return response

        client = OpenCodeClient("http://bridge.invalid", SESSION, None, transport=delayed_transport)
        with patch("bridge.opencode.monotonic", side_effect=lambda: now):
            self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(transport.calls), {"snapshot headers": 1, "follow body": 4, "wait headers": 3}[phase])

    def test_http_reads_rearm_the_socket_even_within_headers(self):
        from io import BytesIO

        now = 0.0
        timeouts = []

        class Trickle(BytesIO):
            def readinto(self, buffer):
                nonlocal now
                now += 11
                return super().readinto(memoryview(buffer)[:1])

        sock = MagicMock()
        sock.send.side_effect = lambda data: len(data)
        sock.makefile.side_effect = [BytesIO(), Trickle(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")]
        sock.settimeout.side_effect = timeouts.append
        with patch("bridge.opencode.monotonic", side_effect=lambda: now):
            client = OpenCodeClient("http://bridge.invalid", SESSION, None)
            with patch("bridge.opencode.HTTPConnection.connect", lambda connection: setattr(connection, "sock", sock)):
                self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(timeouts[-3:], [30, 19, 8])

    def test_early_idle_retries_only_a_valid_unfinished_prefix(self):
        client = self.make([log(), ACCEPTED, IDLE, log(*PROOF[:3]), log(*PROOF)])
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")
        self.assertEqual([c["path"] for c in self.transport.calls[-2:]], [LOG + "?after=0&follow=false"] * 2)

    def test_early_idle_retries_are_bounded(self):
        client = self.make([log(), ACCEPTED, IDLE, log(), log(), log()])
        self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.transport.calls), 6)

    def test_address_attempts_share_deadline(self):
        now = 0.0
        addresses = [(socket.AF_INET, socket.SOCK_STREAM, 0, "", (f"192.0.2.{i}", 80)) for i in (1, 2, 3)]
        first, second = MagicMock(), MagicMock()

        def fail_connect(address):
            nonlocal now
            now += 20
            raise OSError("fixture refusal")

        first.connect.side_effect = second.connect.side_effect = fail_connect
        with (
            patch("bridge.opencode.monotonic", side_effect=lambda: now),
            patch("socket.getaddrinfo", return_value=addresses),
            patch("socket.socket", side_effect=[first, second]) as factory,
        ):
            self.assertIsNone(OpenCodeClient("http://bridge.invalid", SESSION, None).run("wake", OPERATION, {}))
        self.assertEqual(factory.call_count, 2)
        first.settimeout.assert_called_once_with(30)
        second.settimeout.assert_called_once_with(10)
        first.close.assert_called_once()
        second.close.assert_called_once()

    def test_late_dns_cannot_open_a_socket(self):
        from threading import Event

        entered, release, returned = Event(), Event(), Event()

        def resolve(*args, **kwargs):
            entered.set()
            release.wait(2)
            returned.set()
            return [(2, 1, 0, "", ("192.0.2.1", 80))]

        with (
            patch("bridge.opencode._TIMEOUT", 0.1),
            patch("socket.getaddrinfo", side_effect=resolve),
            patch("socket.socket") as factory,
        ):
            try:
                self.assertIsNone(OpenCodeClient("http://bridge.invalid", SESSION, None).run("wake", OPERATION, {}))
                self.assertTrue(entered.is_set())
                self.assertFalse(returned.is_set())
            finally:
                release.set()
            self.assertTrue(returned.wait(1))
            factory.assert_not_called()

    def test_body_write_cannot_start_after_headers_exhaust_deadline(self):
        now = 0.0
        sock = MagicMock()

        def send_headers(data):
            nonlocal now
            now = 31.0
            return len(data)

        sock.send.side_effect = send_headers
        with (
            patch("bridge.opencode.monotonic", side_effect=lambda: now),
            patch("bridge.opencode.HTTPConnection.connect", lambda connection: setattr(connection, "sock", sock)),
        ):
            from bridge.opencode import OpenCodeError

            with self.assertRaises(OpenCodeError):
                OpenCodeClient("http://bridge.invalid", SESSION, None).queue("note", OPERATION, {})
        self.assertEqual(sock.send.call_count, 1)
        sock.close.assert_called_once()

    def test_competing_input_after_success_in_the_finite_response_rejects(self):
        client = self.make([log(), ACCEPTED, IDLE, log(*PROOF, delivered(5, "msg_competing"))])
        self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.transport.calls), 4)

    def test_retry_does_not_start_another_request_at_the_deadline(self):
        now = 0.0
        transport = Transport([log(), ACCEPTED, IDLE, log()])

        def delayed_close(method, path, body, headers, stream):
            nonlocal now
            response = transport(method, path, body, headers, stream)
            if path == LOG + "?after=0&follow=false":
                now = 29.95
            return response

        def advance(delay):
            nonlocal now
            now += delay

        client = OpenCodeClient("http://bridge.invalid", SESSION, None, transport=delayed_close)
        with (
            patch("bridge.opencode.monotonic", side_effect=lambda: now),
            patch("bridge.opencode.sleep", side_effect=advance) as pause,
        ):
            self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertAlmostEqual(pause.call_args.args[0], 0.05)
        self.assertEqual(len(transport.calls), 4)

    def test_default_ports_passed_to_resolver(self):
        for scheme, port in (("http", 80), ("https", 443)):
            with self.subTest(scheme=scheme), patch("socket.getaddrinfo", return_value=[]) as resolve:
                client = OpenCodeClient(f"{scheme}://bridge.invalid", SESSION, None)
                self.assertIsNone(client.run("wake", OPERATION, {}))
                resolve.assert_called_once()
                self.assertEqual(resolve.call_args.args, ("bridge.invalid", port))

    def test_tls_partial_writes_use_remaining_budget(self):
        from bridge.opencode import OpenCodeError

        now = 0.0
        sock = MagicMock()

        def partial_send(data):
            nonlocal now
            now += 16
            return 1

        sock.send.side_effect = partial_send
        with (
            patch("bridge.opencode.monotonic", side_effect=lambda: now),
            patch("bridge.opencode.HTTPSConnection.connect", lambda connection: setattr(connection, "sock", sock)),
            self.assertRaises(OpenCodeError),
        ):
            OpenCodeClient("https://bridge.invalid", SESSION, None).queue("note", OPERATION, {})
        sock.sendall.assert_not_called()
        self.assertEqual([call.args[0] for call in sock.settimeout.call_args_list], [30, 14])
        parts = [bytes(call.args[0]) for call in sock.send.call_args_list]
        self.assertEqual(len(parts), 2)
        self.assertEqual(parts[1], parts[0][1:])
        sock.close.assert_called_once()

    def test_dns_slot_not_leaked_on_expiry_or_worker_start_failure(self):
        from threading import BoundedSemaphore

        from bridge.opencode import _resolve

        for mode in ("expired", "constructor", "start"):
            with self.subTest(mode=mode):
                slots = BoundedSemaphore(1)
                with (
                    patch("bridge.opencode._DNS_SLOTS", slots),
                    patch("bridge.opencode.monotonic", return_value=30 if mode == "expired" else 0),
                    patch("bridge.opencode.Thread") as worker,
                ):
                    if mode == "constructor":
                        worker.side_effect = RuntimeError("fixture worker failure")
                    else:
                        worker.return_value.start.side_effect = RuntimeError("fixture worker failure")
                    with self.assertRaises(OSError):
                        _resolve("bridge.invalid", 80, 30)
                self.assertTrue(slots.acquire(blocking=False))

    def test_dns_wait_recomputes_budget_after_worker_start(self):
        from bridge.opencode import _resolve

        now = 0.0

        def start():
            nonlocal now
            now = 12.0

        with (
            patch("bridge.opencode.monotonic", side_effect=lambda: now),
            patch("bridge.opencode._DNS_SLOTS"),
            patch("bridge.opencode.Thread") as worker,
            patch("bridge.opencode.Queue") as queue,
        ):
            worker.return_value.start.side_effect = start
            queue.return_value.get.return_value = []
            self.assertEqual(_resolve("bridge.invalid", 80, 30), [])
        queue.return_value.get.assert_called_once_with(timeout=18)

    def test_socket_creation_failure_tries_next_address(self):
        from bridge.opencode import _connect

        sock = MagicMock()
        addresses = [(2, 1, 0, "", (f"192.0.2.{i}", 80)) for i in (1, 2)]
        with (
            patch("bridge.opencode.monotonic", return_value=0),
            patch("bridge.opencode._resolve", return_value=addresses),
            patch("socket.socket", side_effect=[OSError("fixture socket failure"), sock]),
        ):
            self.assertIs(_connect("bridge.invalid", 80, 30), sock)
        sock.connect.assert_called_once_with(("192.0.2.2", 80))
