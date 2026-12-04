import json
import socket
from base64 import b64encode
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection, IncompleteRead
from io import BufferedReader, RawIOBase
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread
from time import monotonic, sleep
from typing import Protocol
from urllib.parse import quote, urlsplit

_TIMEOUT = 30.0
_LOG_ATTEMPTS = 3
_LOG_RETRY_DELAY = 0.1
_DNS_SLOTS = BoundedSemaphore(4)
_UNFINISHED = object()
_DELIVERED = "session.inbox.delivered"
_ENQUEUED = "session.inbox.enqueued"
_STARTED = "session.execution.started"
_SUCCEEDED = "session.execution.succeeded"
_FAILED = frozenset({"session.execution.failed", "session.execution.interrupted"})
_TEXT = "session.text.ended"


class OpenCodeError(RuntimeError):
    pass


class _Response(Protocol):
    status: int
    content_type: str

    def stream(self) -> Iterator[bytes]: ...


Transport = Callable[[str, str, dict | None, dict[str, str], bool], _Response]


def _remaining(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("OpenCode deadline exceeded")
    return remaining


def _resolve(host: str, port: int, deadline: float) -> list:
    slots = _DNS_SLOTS
    outcome: Queue = Queue(maxsize=1)
    if not slots.acquire(blocking=False):
        raise TimeoutError("OpenCode resolution limit reached")

    def resolve() -> None:
        try:
            outcome.put(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM))
        except (OSError, UnicodeError) as error:
            outcome.put(error)
        finally:
            slots.release()

    started = False
    try:
        _remaining(deadline)
        Thread(target=resolve, daemon=True).start()
        started = True
    except RuntimeError:
        raise OSError("Unable to start OpenCode resolution") from None
    finally:
        if not started:
            slots.release()
    try:
        result = outcome.get(timeout=_remaining(deadline))
    except Empty:
        raise TimeoutError("OpenCode deadline exceeded") from None
    if isinstance(result, BaseException):
        raise result
    return result


def _connect(host: str, port: int, deadline: float):
    attempts = _resolve(host, port, deadline)
    error = OSError("OpenCode has no addresses")
    for family, kind, proto, _, address in attempts:
        _remaining(deadline)
        sock = None
        try:
            sock = socket.socket(family, kind, proto)
            sock.settimeout(_remaining(deadline))
            sock.connect(address)
            sock.settimeout(_remaining(deadline))
        except OSError as failure:
            error = failure
            if sock is not None:
                sock.close()
            continue
        return sock
    raise error


class _DeadlineReader(RawIOBase):
    def __init__(self, source, sock, deadline: float):
        self._source = source
        self._socket = sock
        self._deadline = deadline

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        self._socket.settimeout(_remaining(self._deadline))
        size = self._source.readinto(buffer)
        _remaining(self._deadline)
        return size

    def close(self) -> None:
        try:
            self._source.close()
        finally:
            super().close()


def _http_chunks(response: HTTPResponse) -> Iterator[bytes]:
    while chunk := response.read1(65536):
        yield chunk
    if response.length:
        raise IncompleteRead(b"", response.length)


def _lines(chunks: Iterator[bytes], deadline: float) -> Iterator[bytes]:
    pending = b""
    while True:
        _remaining(deadline)
        chunk = next(chunks, None)
        _remaining(deadline)
        if chunk is None:
            if pending:
                raise OpenCodeError("Incomplete OpenCode event stream")
            return
        *lines, pending = (pending + chunk).split(b"\n")
        yield from lines


def _sse_events(chunks: Iterator[bytes], deadline: float) -> Iterator[dict]:
    event = ""
    data: list[str] = []
    for raw in _lines(chunks, deadline):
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
    if event or data:
        raise OpenCodeError("Incomplete OpenCode event stream")


class OpenCodeClient:
    def __init__(self, base_url: str, session_id: str, password: str | None, *, transport: Transport | None = None):
        self._transport = transport
        error = "OpenCode requires an HTTP(S) base URL with a valid port and without credentials, query or fragment"
        try:
            parts = urlsplit(base_url)
            port = parts.port
        except ValueError:
            raise ValueError(error) from None
        if (
            parts.scheme not in {"http", "https"}
            or not parts.hostname
            or parts.username is not None
            or port == 0
            or "?" in base_url
            or "#" in base_url
            or any(char.isspace() or ord(char) < 32 for char in base_url)
        ):
            raise ValueError(error)
        self._connection = HTTPSConnection if parts.scheme == "https" else HTTPConnection
        self._host = parts.hostname
        self._port = port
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
    def _request(
        self, method: str, path: str, deadline: float, body: dict | None = None, *, stream: bool = False
    ) -> Iterator[Iterator[bytes]]:
        headers = {"Accept": "text/event-stream" if stream else "application/json"}
        if self._authorization is not None:
            headers["Authorization"] = self._authorization
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            _remaining(deadline)
            if self._transport is not None:
                response = self._transport(method, path, body, headers, stream)
                _remaining(deadline)
                self._check_response(response.status, response.content_type, stream)
                yield response.stream() if stream else iter(())
            else:
                with self._http_request(method, path, body, headers, stream, deadline) as chunks:
                    yield chunks
            _remaining(deadline)
        except (OSError, HTTPException):
            raise OpenCodeError("OpenCode HTTP request failed") from None

    @staticmethod
    def _check_response(status: int, content_type: str, stream: bool) -> None:
        if not 200 <= status < 300:
            raise OpenCodeError(f"OpenCode returned HTTP {status}")
        if stream and content_type != "text/event-stream":
            raise OpenCodeError("Expected an OpenCode event stream")

    @contextmanager
    def _http_request(self, method, path, body, headers, stream, deadline) -> Iterator[Iterator[bytes]]:
        connection = self._connection(self._host, self._port, timeout=_remaining(deadline))

        def connect(address, _timeout, _source_address):
            host, port = address
            return _connect(host, port, deadline)

        def response_factory(sock, *args, **kwargs):
            response = HTTPResponse(sock, *args, **kwargs)
            response.fp.close()
            response.fp = BufferedReader(_DeadlineReader(sock.makefile("rb", buffering=0), sock, deadline))
            return response

        def send_with_deadline(data):
            sock = connection.sock
            view = memoryview(data)
            while view:
                sock.settimeout(_remaining(deadline))
                written = sock.send(view)
                if written <= 0:
                    raise OSError("OpenCode send made no progress")
                view = view[written:]
            _remaining(deadline)

        connection._create_connection = connect
        connection.response_class = response_factory
        connection.send = send_with_deadline
        try:
            connection.connect()
            _remaining(deadline)
            payload = None if body is None else json.dumps(body).encode()
            connection.request(method, path, body=payload, headers=headers)
            with connection.getresponse() as response:
                _remaining(deadline)
                self._check_response(response.status, response.headers.get_content_type(), stream)
                yield _http_chunks(response) if stream else iter(())
        finally:
            connection.close()

    def _submit(self, text: str, inbox_id: str, metadata: dict, deadline: float, *, resume: bool) -> None:
        body = {"id": inbox_id, "text": text, "metadata": metadata, "delivery": "queue", "resume": resume}
        with self._request("POST", self._synthetic, deadline, body):
            pass

    def _log(self, query: str, deadline: float) -> Iterator[tuple[int, str, dict]]:
        with self._request("GET", f"{self._experimental}/log?{query}", deadline, stream=True) as chunks:
            for event in _sse_events(chunks, deadline):
                kind = event["type"]
                durable = event.get("durable")
                if durable is None and kind not in {_DELIVERED, _ENQUEUED, _STARTED, _SUCCEEDED, _TEXT, *_FAILED}:
                    continue
                if not isinstance(durable, dict):
                    raise OpenCodeError("Missing OpenCode durable sequence")
                seq, data = durable.get("seq"), event.get("data")
                if (
                    type(seq) is not int
                    or seq < 0
                    or not isinstance(data, dict)
                    or durable.get("aggregateID") != self._session
                    or data.get("sessionID") != self._session
                ):
                    raise OpenCodeError("Invalid OpenCode durable event")
                if kind in {_DELIVERED, _ENQUEUED} and not isinstance(data.get("inboxID"), str):
                    raise OpenCodeError("Missing OpenCode inbox ID")
                yield seq, kind, data

    def _snapshot(self, deadline: float) -> tuple[int, set[str]]:
        watermark, known_inbox = 0, set()
        for seq, kind, data in self._log("follow=false", deadline):
            if seq <= watermark:
                raise OpenCodeError("Invalid OpenCode event order")
            watermark = seq
            if kind in {_ENQUEUED, _DELIVERED}:
                known_inbox.add(data["inboxID"])
        return watermark, known_inbox

    def _reply(self, watermark: int, known_inbox: set[str], inbox_id: str, deadline: float) -> str | None:
        matched = started = completed = False
        texts: list[str] = []
        parts: set[tuple[str, int]] = set()
        previous = watermark
        events = self._log(f"after={watermark}&follow=false", deadline)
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
                    elif matched or current not in known_inbox:
                        return None
                elif kind in _FAILED:
                    return None
                elif kind == _STARTED:
                    if not matched or started:
                        return None
                    started = True
                elif kind == _SUCCEEDED:
                    if not started or not texts or completed:
                        return None
                    completed = True
                elif kind == _TEXT:
                    message, ordinal, text = data.get("assistantMessageID"), data.get("ordinal"), data.get("text")
                    if not isinstance(message, str) or type(ordinal) is not int or ordinal < 0 or not isinstance(text, str):
                        return None
                    if matched:
                        if not started or completed:
                            return None
                        key = (message, ordinal)
                        if key in parts:
                            return None
                        parts.add(key)
                        texts.append(text)
        finally:
            events.close()
        if not completed:
            return _UNFINISHED
        reply = "\n\n".join(texts)
        return reply if reply.strip() else None

    def queue(self, text: str, operation_id: str, metadata: dict) -> None:
        self._submit(text, f"msg_{operation_id}", metadata, monotonic() + _TIMEOUT, resume=False)

    def run(self, text: str, operation_id: str, metadata: dict) -> str | None:
        inbox_id = f"msg_{operation_id}"
        deadline = monotonic() + _TIMEOUT
        try:
            watermark, known_inbox = self._snapshot(deadline)
            self._submit(text, inbox_id, metadata, deadline, resume=True)
            with self._request("POST", f"{self._experimental}/wait", deadline):
                pass
            for attempt in range(_LOG_ATTEMPTS):
                reply = self._reply(watermark, known_inbox, inbox_id, deadline)
                if reply is not _UNFINISHED:
                    return reply
                if attempt + 1 < _LOG_ATTEMPTS:
                    sleep(min(_LOG_RETRY_DELAY, _remaining(deadline)))
        except (OpenCodeError, ValueError, TypeError):
            pass
        return None
