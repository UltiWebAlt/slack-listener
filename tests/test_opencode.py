import json
import socket
import unittest
from base64 import b64decode
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import UUID

from bridge.discovery import Service
from bridge.opencode import OpenCodeClient, OpenCodeError
from bridge.resilient import ResilientClient

SESSION = "ses_bridge"
SYNTHETIC = f"/api/session/{SESSION}/synthetic"
EVENTS = "/api/event?resume=true"
OPERATION = "event-one"
INBOX_ID = "msg_event-one"
ATTEMPT = UUID(int=1)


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
PROOF = (
    durable(1, "inbox.enqueued", inboxID=INBOX_ID, item={"payload": {"metadata": {"bridge_attempt": ATTEMPT.hex}}}),
    durable(2, "execution.started"),
    delivered(3),
    text(4),
    durable(5, "execution.succeeded"),
)


def log(*events):
    return 200, "text/event-stream", sse(*events)


def other_session(events):
    return [
        dict(item, durable={**item["durable"], "aggregateID": "ses_other"}, data={**item["data"], "sessionID": "ses_other"})
        for item in events
    ]


def backlog(seq):
    return durable(seq, "inbox.enqueued", inboxID="msg_backlog")


class OpenCodeClientTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch("bridge.opencode.uuid4", return_value=ATTEMPT))

    def make(self, responses):
        self.transport = Transport(responses)
        return OpenCodeClient("http://bridge.invalid", SESSION, None, transport=self.transport)

    def test_endpoint_exposes_the_configured_service(self):
        client = OpenCodeClient("http://bridge.invalid", SESSION, "secret", transport=Transport([]))
        self.assertEqual(client.endpoint, ("http://bridge.invalid", "secret"))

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

    def reply(self, *events):
        return self.make([log(*events), ACCEPTED]).run("wake", OPERATION, {})

    def test_run_replies_only_with_its_correlated_completion(self):
        client = self.make([log(*PROOF), ACCEPTED])
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")
        self.assertEqual([call["path"] for call in self.transport.calls], [EVENTS, SYNTHETIC])
        self.assertEqual(self.transport.calls[1]["method"], "POST")
        self.assertEqual(
            self.transport.calls[1]["body"],
            {
                "id": INBOX_ID,
                "text": "wake",
                "metadata": {"bridge_attempt": ATTEMPT.hex},
                "delivery": "queue",
                "resume": True,
            },
        )

    def test_reused_inbox_id_does_not_match_another_submission(self):
        old_enqueue = durable(
            1, "inbox.enqueued", inboxID=INBOX_ID, item={"payload": {"metadata": {"bridge_attempt": "older"}}}
        )
        client = self.make([log(old_enqueue, *PROOF[1:]), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))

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

    def test_sessions_lists_the_data_array(self):
        client = self.make([(200, "application/json", b'{"data": [{"id": "ses_x"}]}')])
        self.assertEqual(client.sessions(), [{"id": "ses_x"}])
        self.assertEqual(self.transport.calls[0]["method"], "GET")
        self.assertEqual(self.transport.calls[0]["path"], "/api/session")

    def test_sessions_rejects_a_non_list(self):
        for body in (b'{"data": {}}', b'{"data": [1]}', b'{"data": null}'):
            with self.subTest(body=body):
                client = self.make([(200, "application/json", body)])
                with self.assertRaises(OpenCodeError):
                    client.sessions()

    def test_context_accepts_a_large_payload(self):
        message = {"id": "msg_big", "type": "assistant", "content": [{"type": "text", "text": "x" * 70000}]}
        body = json.dumps({"data": [message]}).encode()
        client = self.make([(200, "application/json", body)])
        self.assertEqual(client.context(SESSION), [message])

    def test_resilient_client_delegates_sessions(self):
        class FakeInner:
            def __init__(self, url, session_id, password, run_timeout=None):
                self.url = url

            def sessions(self):
                return [{"id": "ses_x"}]

        resilient = ResilientClient(Path("service.json"), SESSION, discover=lambda path: Service("http://127.0.0.1:9", "pw"))
        with patch("bridge.resilient.OpenCodeClient", FakeInner):
            self.assertEqual(resilient.sessions(), [{"id": "ses_x"}])

    def test_http_and_stream_errors_fail_closed(self):
        error = (503, "text/plain", b"")
        for responses in (
            [(503, "text/event-stream", sse(*PROOF))],
            [log(*PROOF), error],
            [(200, "text/event-stream", b"data: broken\n\n" + sse(*PROOF)), ACCEPTED],
            [(200, "text/event-stream", sse(*PROOF)[:-2]), ACCEPTED],
        ):
            with self.subTest(length=len(responses)):
                client = self.make(responses)
                self.assertIsNone(client.run("wake", OPERATION, {}))
                self.assertEqual(len(self.transport.calls), len(responses))

    def test_preexisting_input_is_allowed_before_the_target(self):
        client = self.make(
            [
                log(*PROOF[:2], delivered(3, "msg_backlog"), delivered(4), text(5), durable(6, "execution.succeeded")),
                ACCEPTED,
            ]
        )
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")

    def test_uncorrelated_completions_and_failures_never_reply(self):
        enqueue, start, delivery, _reply, success = PROOF
        for case, events in {
            "text before delivery": (enqueue, start, text(3), delivered(4), success),
            "early completion": (
                enqueue,
                start,
                delivery,
                durable(4, "execution.succeeded"),
                text(5),
                durable(6, "execution.succeeded"),
            ),
            "failed": (*PROOF[:-1], durable(5, "execution.failed"), durable(6, "execution.succeeded")),
            "interrupted": (*PROOF[:-1], durable(5, "execution.interrupted"), durable(6, "execution.succeeded")),
        }.items():
            with self.subTest(case=case):
                self.assertIsNone(self.reply(*events))

    def test_a_run_delivered_after_a_previous_turn_completes_replies(self):
        events = (
            PROOF[0],
            durable(2, "execution.started"),
            durable(3, "execution.succeeded"),
            delivered(4),
            durable(5, "execution.started"),
            text(6),
            durable(7, "execution.succeeded"),
        )
        self.assertEqual(self.reply(*events), "A correlated reply")

    def test_delivery_does_not_need_a_prior_execution_marker(self):
        events = (PROOF[0], delivered(2), text(3), durable(4, "execution.succeeded"))
        self.assertEqual(self.reply(*events), "A correlated reply")

    def test_a_queued_run_ignores_work_completed_before_delivery(self):
        events = (
            PROOF[0],
            durable(3, "text.ended", SESSION, assistantMessageID="msg_other", ordinal=0, text="other work"),
            durable(4, "execution.succeeded"),
            durable(5, "execution.started"),
            delivered(6),
            text(7),
            durable(8, "execution.succeeded"),
        )
        self.assertEqual(self.reply(*events), "A correlated reply")

    def test_target_enqueue_must_anchor_the_execution(self):
        for events in (
            PROOF[1:],
            (
                PROOF[1],
                durable(3, "inbox.enqueued", inboxID=INBOX_ID, item={"payload": {"metadata": {"bridge_attempt": "older"}}}),
                delivered(4),
                text(5),
                durable(6, "execution.succeeded"),
            ),
            (*PROOF[:3], durable(4, "inbox.enqueued", inboxID=INBOX_ID), text(5), durable(6, "execution.succeeded")),
        ):
            with self.subTest(events=[event["type"] for event in events]):
                self.assertIsNone(self.reply(*events))

    def test_durable_identity_is_required(self):
        for section, field, value in (
            ("durable", "aggregateID", "ses_other"),
            ("durable", "aggregateID", None),
            ("durable", "seq", None),
            ("durable", "seq", True),
            ("data", "sessionID", None),
            ("data", "sessionID", "ses_other"),
            ("data", "sessionID", "missing"),
            ("data", "sessionID", True),
        ):
            with self.subTest(field=field, value=value):
                event = text(4)
                if value == "missing":
                    del event[section][field]
                else:
                    event[section][field] = value
                self.assertIsNone(self.reply(*PROOF[:3], event, text(5, ordinal=1), durable(6, "execution.succeeded")))

    def test_duplicate_sequences_are_rejected(self):
        self.assertIsNone(self.reply(PROOF[0], backlog(1), *PROOF[1:]))

    def test_a_text_part_that_started_before_delivery_is_ignored(self):
        early = durable(3, "text.started", assistantMessageID="msg_reply", ordinal=0)
        late = self.reply(*PROOF[:2], early, delivered(4), text(5), durable(6, "execution.succeeded"))
        self.assertEqual(late, "A correlated reply")

    def test_sequence_validation_includes_other_durable_events_in_the_session(self):
        for seq, expected in ((2, None), (1, None), (3, "A correlated reply")):
            with self.subTest(seq=seq):
                extra = durable(seq, "inbox.cancelled", inboxID="msg_other")
                events = (
                    PROOF[0],
                    durable(2, "execution.started"),
                    extra,
                    delivered(4),
                    text(5),
                    durable(6, "execution.succeeded"),
                )
                self.assertEqual(self.reply(*events), expected)

    def test_deeply_nested_event_returns_no_reply(self):
        nested = b"data: " + b"[" * 2000 + b"0" + b"]" * 2000 + b"\n\n"
        client = self.make([(200, "text/event-stream", nested + sse(*PROOF)), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))

    def test_recognized_markers_without_durable_data_abort(self):
        client = self.make([(200, "text/event-stream", sse({"type": "session.execution.started"}) + sse(*PROOF)), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))

    def test_url_parse_failures_are_sanitized(self):
        for url in (
            "http://[broken",
            "http://bridge.invalid:fixture",
            "http://bridge.invalid:65536",
            "http://bridge.invalid:0",
        ):
            with self.assertRaisesRegex(ValueError, "^OpenCode requires an HTTP\\(S\\) base URL"):
                OpenCodeClient(url, SESSION, None)

    def test_deadline_covers_stream_headers_and_body(self):
        for phase in ("headers", "body"):
            with self.subTest(phase=phase):
                self.check_deadline_phase(phase)

    def check_deadline_phase(self, phase):
        now = 0.0
        transport = Transport([log(*PROOF[:2]), ACCEPTED])

        def delayed_transport(method, path, body, headers, stream):
            nonlocal now
            response = transport(method, path, body, headers, stream)
            if phase == "headers":
                now = 31.0
            else:

                def chunks():
                    nonlocal now
                    yield response.body
                    now = 31.0

                response.stream = chunks
            return response

        client = OpenCodeClient("http://bridge.invalid", SESSION, None, transport=delayed_transport)
        with patch("bridge.opencode.monotonic", side_effect=lambda: now):
            self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(transport.calls), {"headers": 1, "body": 2}[phase])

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

    def test_an_unfinished_stream_never_replies(self):
        client = self.make([log(*PROOF[:-1]), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.transport.calls), 2)

    def test_events_stream_ignores_other_sessions_by_default(self):
        client = self.make([log(*other_session(PROOF), *PROOF), ACCEPTED])
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")
        self.assertEqual(len(self.transport.calls), 2)

    def test_events_stream_opens_before_the_submission(self):
        client = self.make([log(*PROOF), ACCEPTED])
        self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")
        self.assertEqual([call["path"] for call in self.transport.calls], [EVENTS, SYNTHETIC])
        self.assertEqual((self.transport.calls[0]["method"], self.transport.calls[0]["stream"]), ("GET", True))

    def test_foreign_session_correlation_is_rejected(self):
        client = self.make([log(*other_session(PROOF)), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))

    def test_a_whitespace_only_completion_never_replies(self):
        client = self.make([log(*PROOF[:3], text(4, " \n"), PROOF[-1]), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))

    def test_only_one_stream_is_opened_per_run(self):
        client = self.make([log(), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual([c["path"] for c in self.transport.calls], [EVENTS, SYNTHETIC])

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

    def test_input_delivered_after_the_target_does_not_reply(self):
        client = self.make([log(*PROOF[:-1], delivered(5, "msg_competing"), durable(6, "execution.succeeded")), ACCEPTED])
        self.assertIsNone(client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.transport.calls), 2)

    def test_a_completed_run_replies_before_the_stream_closes(self):
        now = 0.0
        transport = Transport([log(*PROOF), ACCEPTED])

        def delayed_transport(method, path, body, headers, stream):
            response = transport(method, path, body, headers, stream)
            if path == EVENTS:

                def chunks():
                    nonlocal now
                    yield response.body
                    now = 31.0
                    yield b": keepalive\n\n"

                response.stream = chunks
            return response

        client = OpenCodeClient("http://bridge.invalid", SESSION, None, transport=delayed_transport)
        with patch("bridge.opencode.monotonic", side_effect=lambda: now):
            self.assertEqual(client.run("wake", OPERATION, {}), "A correlated reply")

    def test_stream_past_the_deadline_never_replies(self):
        now = 0.0
        transport = Transport([log(*PROOF), ACCEPTED])

        def delayed_close(method, path, body, headers, stream):
            nonlocal now
            response = transport(method, path, body, headers, stream)
            if path == EVENTS:

                def chunks():
                    nonlocal now
                    yield response.body[:10]
                    now = 31.0
                    yield response.body[10:]

                response.stream = chunks
            return response

        client = OpenCodeClient("http://bridge.invalid", SESSION, None, transport=delayed_close)
        with patch("bridge.opencode.monotonic", side_effect=lambda: now):
            self.assertIsNone(client.run("wake", OPERATION, {}))

    def test_default_ports_passed_to_resolver(self):
        for scheme, port in (("http", 80), ("https", 443)):
            with self.subTest(scheme=scheme), patch("socket.getaddrinfo", return_value=[]) as resolve:
                client = OpenCodeClient(f"{scheme}://bridge.invalid", SESSION, None)
                self.assertIsNone(client.run("wake", OPERATION, {}))
                resolve.assert_called_once()
                self.assertEqual(resolve.call_args.args, ("bridge.invalid", port))

    def test_tls_partial_writes_use_remaining_budget(self):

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
