import json
import unittest
from base64 import b64decode
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from unittest.mock import patch

from bridge.opencode import OpenCodeClient

SESSION = "ses_bridge"
SYNTHETIC = f"/api/session/{SESSION}/synthetic"
WAIT = f"/api/experimental/session/{SESSION}/wait"
LOG = f"/api/experimental/session/{SESSION}/log"
OPERATION = "event-one"
INBOX_ID = "msg_event-one"


def durable(seq, kind, session=SESSION, **fields):
    return {
        "id": f"evt_{seq}",
        "created": 0,
        "type": f"session.{kind}",
        "durable": {"seq": seq, "aggregateID": session, "version": 1},
        "data": {"sessionID": session, **fields},
    }


def delivered(seq, inbox_id=INBOX_ID):
    return durable(seq, "inbox.delivered", inboxID=inbox_id)


def text(seq, value="A correlated reply", session=SESSION, ordinal=0):
    return durable(seq, "text.ended", session, assistantMessageID="msg_reply", ordinal=ordinal, text=value)


def sse(*events):
    return b"".join(b"event: message\r\ndata: " + json.dumps(item).encode() + b"\r\n\r\n" for item in events)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def respond(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.calls.append(
            (self.command, self.path, self.headers.get("Authorization"), json.loads(body) if body else None)
        )
        status, content_type, body = self.server.responses.pop(0) if self.server.responses else (500, "text/plain", b"")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        if body is not None:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body is None:
            self.server.release.wait(3)
        else:
            self.wfile.write(body)

    do_GET = do_POST = respond


def log_response(*events):
    return 200, "text/event-stream", sse(*events)


ACCEPTED = (200, "application/json", b"{}")
IDLE = (204, "application/json", b"")


class OpenCodeClientTests(unittest.TestCase):
    def setUp(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.responses = []
        server.calls = []
        server.release = Event()
        self.server = server
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.release.set)
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.client = OpenCodeClient(self.url, SESSION, None)

    def test_queue_is_silent_and_uses_the_same_id_on_retry(self):
        self.server.responses = [ACCEPTED, ACCEPTED]
        password = "unit-test-only"
        client = OpenCodeClient(self.url, SESSION, password)
        for _ in range(2):
            self.assertIsNone(client.queue("inbox text", OPERATION, {"thread": "root"}))
        self.assertEqual(len(self.server.calls), 2)
        for method, path, authorization, payload in self.server.calls:
            self.assertEqual((method, path), ("POST", SYNTHETIC))
            self.assertEqual(authorization.split()[0], "Basic")
            self.assertEqual(b64decode(authorization.split()[1]), f"opencode:{password}".encode())
            self.assertEqual(
                payload,
                {"id": INBOX_ID, "text": "inbox text", "metadata": {"thread": "root"}, "delivery": "queue", "resume": False},
            )

    def test_run_uses_pre_submit_max_sequence_and_exact_inbox_delivery(self):
        previously_queued = durable(2, "inbox.enqueued", inboxID="msg_queued", item={"id": "msg_queued"})
        pre_read = log_response(
            previously_queued,
            text(7, "Previous reply"),
            durable(8, "execution.started"),
            {"type": "log.synced", "aggregateID": SESSION, "seq": 8},
        )
        follow = log_response(
            durable(9, "execution.succeeded"),
            delivered(10, "msg_queued"),
            text(11, "Reply to prior input"),
            durable(12, "execution.succeeded"),
            delivered(13),
            durable(14, "execution.started"),
            text(15, "First part"),
            text(16, "Second part", ordinal=1),
            durable(17, "execution.succeeded"),
            delivered(18, "msg_after_success"),
        )
        self.server.responses = [pre_read, ACCEPTED, follow, IDLE]
        self.assertEqual(self.client.run("wake", OPERATION, {"thread": "root"}), "First part\n\nSecond part")
        self.assertEqual(
            [(method, path) for method, path, _, _ in self.server.calls],
            [("GET", LOG + "?follow=false"), ("POST", SYNTHETIC), ("GET", LOG + "?after=8&follow=true"), ("POST", WAIT)],
        )
        self.assertTrue(all(call[2] is None for call in self.server.calls))
        self.assertEqual(
            self.server.calls[1][3],
            {"id": INBOX_ID, "text": "wake", "metadata": {"thread": "root"}, "delivery": "queue", "resume": True},
        )

    def test_run_rejects_a_competing_wake_after_the_target_text(self):
        self.server.responses = [
            log_response(),
            ACCEPTED,
            log_response(delivered(1), text(2), delivered(3, "msg_competing")),
        ]
        self.assertIsNone(self.client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.server.calls), 3)

    def test_run_allows_a_queued_item_delivered_straight_after_the_prior_execution(self):
        pre_read = log_response(durable(2, "inbox.enqueued", inboxID="msg_queued", item={"id": "msg_queued"}))
        follow = log_response(
            delivered(3, "msg_queued"),
            durable(4, "execution.started"),
            text(5, "Older reply"),
            durable(6, "execution.succeeded"),
            delivered(7),
            text(8, "Correlated reply"),
            durable(9, "execution.succeeded"),
        )
        self.server.responses = [pre_read, ACCEPTED, follow, IDLE]
        self.assertEqual(self.client.run("wake", OPERATION, {}), "Correlated reply")

    def test_run_rejects_unproven_or_competing_results(self):
        success = durable(4, "execution.succeeded")
        idle = {"id": "evt_idle", "created": 0, "type": "session.idle", "data": {"sessionID": SESSION}}
        for case, events in {
            "old reply": (delivered(2), text(1), success),
            "different delivery": (delivered(1, "msg_competing"), text(2), success),
            "competitor before match": (delivered(1, "msg_competing"), delivered(2), text(3), success),
            "duplicate matching delivery": (delivered(1), text(2), delivered(3), success),
            "duplicate text part": (delivered(1), text(2), text(3), success),
            "second execution after text": (
                delivered(1),
                durable(2, "execution.started"),
                text(3),
                durable(4, "execution.started"),
                success,
            ),
            "missing completion": (delivered(1), text(2), idle),
            "wrong session": (delivered(1), text(2, session="ses_other"), success),
            "wrong execution": (delivered(1), text(2), durable(3, "execution.succeeded", "ses_other")),
            "repeated sequence": (delivered(1), text(1), success),
            "execution failure after text": (delivered(1), text(2), durable(3, "execution.failed")),
            "non-durable idle before completion": (delivered(1), text(2), idle),
            "unknown inbox before match": (delivered(1, "msg_unknown"), delivered(2), text(3), success),
        }.items():
            with self.subTest(case=case):
                self.server.calls.clear()
                self.server.responses = [log_response(), ACCEPTED, log_response(*events), IDLE]
                self.assertIsNone(self.client.run("wake", OPERATION, {}))
                self.assertEqual(self.server.calls[2][1], LOG + "?after=0&follow=true")
                self.assertEqual(len(self.server.calls), 3)

    def test_run_rejects_old_execution_after_target_delivery_without_new_text(self):
        pre_read = log_response(text(3, "Previous reply"))
        follow = log_response(delivered(4), durable(5, "execution.succeeded"), text(6), durable(7, "execution.succeeded"))
        self.server.responses = [pre_read, ACCEPTED, follow]
        self.assertIsNone(self.client.run("wake", OPERATION, {}))

    def test_run_rejects_failed_requests_and_invalid_streams(self):
        error = (503, "text/plain", b"unavailable")
        complete = log_response(delivered(1), text(2), durable(3, "execution.succeeded"))
        for case, responses in {
            "pre-read error": [error],
            "pre-read out of order": [log_response(text(4, "Later"), text(3, "Earlier"))],
            "synthetic error": [log_response(), error],
            "follow error": [log_response(), ACCEPTED, error],
            "wait error": [log_response(), ACCEPTED, complete, error],
            "malformed JSON": [log_response(), ACCEPTED, (200, "text/event-stream", b"data: broken\n\n")],
            "truncated event": [log_response(), ACCEPTED, (200, "text/event-stream", complete[2][:-2])],
            "SSE failure": [
                log_response(),
                ACCEPTED,
                (200, "text/event-stream", b"event: effect/http-api/stream/failure\ndata: []\n\n" + complete[2]),
            ],
        }.items():
            with self.subTest(case=case):
                self.server.responses = responses.copy()
                self.server.calls.clear()
                self.assertIsNone(self.client.run("wake", OPERATION, {}))
                self.assertEqual(len(self.server.calls), len(responses))

    def test_run_returns_no_reply_on_stream_timeout(self):
        self.server.responses = [log_response(), ACCEPTED, (200, "text/event-stream", None)]
        with patch("bridge.opencode._TIMEOUT", 0.2):
            self.assertIsNone(self.client.run("wake", OPERATION, {}))
        self.assertEqual(len(self.server.calls), 3)
