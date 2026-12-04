import json
from base64 import b64encode
from collections.abc import Iterator
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection
from time import monotonic
from urllib.parse import quote, urlsplit

_TIMEOUT = 30.0
_DELIVERED = "session.inbox.delivered"
_ENQUEUED = "session.inbox.enqueued"
_STARTED = "session.execution.started"
_SUCCEEDED = "session.execution.succeeded"
_FAILED = frozenset({"session.execution.failed", "session.execution.interrupted"})
_TEXT = "session.text.ended"


class OpenCodeError(RuntimeError):
    pass


def _sse_events(response: HTTPResponse) -> Iterator[dict]:
    deadline = monotonic() + _TIMEOUT
    event = ""
    data: list[str] = []
    while monotonic() < deadline:
        raw = response.readline()
        if monotonic() >= deadline:
            break
        if not raw:
            if data or event or response.length:
                raise OpenCodeError("Incomplete OpenCode event stream")
            return
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line:
            if event in {"error", "effect/http-api/stream/failure"}:
                raise OpenCodeError("OpenCode log stream failed")
            if data:
                item = json.loads("\n".join(data))
                if not isinstance(item, dict) or not isinstance(item.get("type"), str):
                    raise OpenCodeError("Invalid OpenCode event")
                yield item
            event, data = "", []
        else:
            field, _, value = line.partition(":")
            value = value.removeprefix(" ")
            if field == "event":
                event = value
            elif field == "data":
                data.append(value)
    raise OpenCodeError("OpenCode log deadline exceeded")


class OpenCodeClient:
    def __init__(self, base_url: str, session_id: str, password: str | None):
        parts = urlsplit(base_url)
        if (
            parts.scheme not in {"http", "https"}
            or not parts.hostname
            or parts.username is not None
            or parts.query
            or parts.fragment
        ):
            raise ValueError("OpenCode requires an HTTP(S) base URL without credentials, query or fragment")
        self._connection = HTTPSConnection if parts.scheme == "https" else HTTPConnection
        self._host = parts.hostname
        self._port = parts.port
        self._session = session_id
        prefix = parts.path.rstrip("/")
        session_path = f"/session/{quote(session_id, safe='')}"
        self._synthetic = f"{prefix}/api{session_path}/synthetic"
        self._experimental = f"{prefix}/api/experimental{session_path}"
        self._authorization = None
        if password is not None:
            token = b64encode(f"opencode:{password}".encode()).decode("ascii")
            self._authorization = f"Basic {token}"

    @contextmanager
    def _request(self, method: str, path: str, body: dict | None = None, *, stream: bool = False) -> Iterator[HTTPResponse]:
        headers = {"Accept": "text/event-stream" if stream else "application/json"}
        if self._authorization is not None:
            headers["Authorization"] = self._authorization
        payload = None
        if body is not None:
            payload = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        connection = self._connection(self._host, self._port, timeout=_TIMEOUT)
        try:
            connection.request(method, path, body=payload, headers=headers)
            with connection.getresponse() as response:
                if not 200 <= response.status < 300:
                    raise OpenCodeError(f"OpenCode returned HTTP {response.status}")
                if stream and response.headers.get_content_type() != "text/event-stream":
                    raise OpenCodeError("Expected an OpenCode event stream")
                yield response
        except (OSError, HTTPException):
            raise OpenCodeError("OpenCode HTTP request failed") from None
        finally:
            connection.close()

    def _submit(self, text: str, inbox_id: str, metadata: dict, *, resume: bool) -> None:
        body = {"id": inbox_id, "text": text, "metadata": metadata, "delivery": "queue", "resume": resume}
        with self._request("POST", self._synthetic, body):
            pass

    def _log(self, query: str) -> Iterator[tuple[int, str, dict]]:
        with self._request("GET", f"{self._experimental}/log?{query}", stream=True) as response:
            for event in _sse_events(response):
                kind = event["type"]
                durable = event.get("durable")
                if durable is None and kind not in {_DELIVERED, _ENQUEUED, _STARTED, _SUCCEEDED, _TEXT, *_FAILED}:
                    continue
                if not isinstance(durable, dict):
                    raise OpenCodeError("Missing OpenCode durable sequence")
                seq, data = durable.get("seq"), event.get("data")
                if type(seq) is not int or seq < 0 or not isinstance(data, dict) or data.get("sessionID") != self._session:
                    raise OpenCodeError("Invalid OpenCode durable event")
                if kind in {_DELIVERED, _ENQUEUED} and not isinstance(data.get("inboxID"), str):
                    raise OpenCodeError("Missing OpenCode inbox ID")
                yield seq, kind, data

    def _snapshot(self) -> tuple[int, set[str]]:
        watermark, known_inbox = 0, set()
        for seq, kind, data in self._log("follow=false"):
            if seq <= watermark:
                raise OpenCodeError("Invalid OpenCode event order")
            watermark = seq
            if kind in {_ENQUEUED, _DELIVERED}:
                known_inbox.add(data["inboxID"])
        return watermark, known_inbox

    def _reply(self, watermark: int, known_inbox: set[str], inbox_id: str) -> str | None:
        matched = started = False
        texts: list[str] = []
        parts: set[tuple[str, int]] = set()
        previous = watermark
        events = self._log(f"after={watermark}&follow=true")
        try:
            for seq, kind, data in events:
                if seq <= previous:
                    return None
                previous = seq
                if kind == _DELIVERED:
                    current = data["inboxID"]
                    if current == inbox_id:
                        if matched:
                            return None
                        matched = True
                    elif current not in known_inbox:
                        return None
                elif kind in _FAILED:
                    return None
                elif kind == _STARTED:
                    if matched and (started or texts):
                        return None
                    started = True
                elif kind == _SUCCEEDED:
                    if matched:
                        reply = "\n\n".join(texts)
                        return reply if reply.strip() else None
                    started = False
                elif kind == _TEXT:
                    message, ordinal, text = data.get("assistantMessageID"), data.get("ordinal"), data.get("text")
                    if not isinstance(message, str) or type(ordinal) is not int or ordinal < 0 or not isinstance(text, str):
                        return None
                    if matched:
                        key = (message, ordinal)
                        if key in parts:
                            return None
                        parts.add(key)
                        texts.append(text)
        finally:
            events.close()
        return None

    def queue(self, text: str, operation_id: str, metadata: dict) -> None:
        self._submit(text, f"msg_{operation_id}", metadata, resume=False)

    def run(self, text: str, operation_id: str, metadata: dict) -> str | None:
        inbox_id = f"msg_{operation_id}"
        try:
            watermark, known_inbox = self._snapshot()
            self._submit(text, inbox_id, metadata, resume=True)
            reply = self._reply(watermark, known_inbox, inbox_id)
            if reply is None:
                return None
            with self._request("POST", f"{self._experimental}/wait"):
                return reply
        except (OpenCodeError, ValueError, TypeError):
            return None
