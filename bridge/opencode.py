import json
import logging
import re
import socket
from base64 import b64encode
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection, IncompleteRead
from io import BufferedReader, RawIOBase
from pathlib import Path
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread
from time import monotonic
from typing import Protocol
from urllib.parse import quote, urlsplit
from uuid import uuid4

_TIMEOUT = 30.0
_RUN_TIMEOUT = 300.0
_SESSION_RESPONSE_LIMIT = 65536
_CONTEXT_RESPONSE_LIMIT = 8 * 1024 * 1024
_DNS_SLOTS = BoundedSemaphore(4)
_DELIVERED = "session.inbox.delivered"
_ENQUEUED = "session.inbox.enqueued"
_STARTED = "session.execution.started"
_SUCCEEDED = "session.execution.succeeded"
_FAILED = frozenset({"session.execution.failed", "session.execution.interrupted"})
_TEXT = "session.text.ended"
_TEXT_STARTED = "session.text.started"
_ATTEMPT = "bridge_attempt"
_SESSION_ID = re.compile(r"ses_[A-Za-z0-9_-]{1,128}")
_CORRELATED = frozenset({_DELIVERED, _ENQUEUED, _STARTED, _SUCCEEDED, _TEXT, _TEXT_STARTED, *_FAILED})


class OpenCodeError(RuntimeError):
    retryable = False


class OpenCodeUnavailable(OpenCodeError):
    retryable = True


logger = logging.getLogger(__name__)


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
                try:
                    item = json.loads("\n".join(data))
                except RecursionError:
                    raise OpenCodeError("Invalid OpenCode event") from None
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
    def __init__(
        self,
        base_url: str,
        session_id: str,
        password: str | None,
        *,
        transport: Transport | None = None,
        run_timeout: float | None = None,
    ):
        self._transport = transport
        self._run_timeout = run_timeout
        self._session = session_id
        self._apply(base_url, password)

    def _apply(self, base_url: str, password: str | None) -> None:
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
        self._endpoint = (base_url, password)
        prefix = parts.path.rstrip("/")
        self._sessions = f"{prefix}/api/session"
        session_path = f"/session/{quote(self._session, safe='')}"
        self._synthetic = f"{prefix}/api{session_path}/synthetic"
        self._events = f"{prefix}/api/event"
        self._authorization = None
        if password is not None:
            token = b64encode(f"opencode:{password}".encode()).decode("ascii")
            self._authorization = f"Basic {token}"

    @property
    def endpoint(self) -> tuple[str, str | None]:
        return self._endpoint

    def rediscover(self, base_url: str, password: str | None) -> bool:
        if (base_url, password) == self._endpoint:
            return False
        self._apply(base_url, password)
        return True

    @contextmanager
    def _request(
        self,
        method: str,
        path: str,
        deadline: float,
        body: dict | None = None,
        *,
        stream: bool = False,
        read_body: bool = False,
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
                yield response.stream() if stream or read_body else iter(())
            else:
                with self._http_request(method, path, body, headers, stream, deadline, read_body=read_body) as chunks:
                    yield chunks
            _remaining(deadline)
        except (OSError, HTTPException):
            raise OpenCodeUnavailable("OpenCode HTTP request failed") from None

    @staticmethod
    def _check_response(status: int, content_type: str, stream: bool) -> None:
        if not 200 <= status < 300:
            error = OpenCodeUnavailable if status >= 500 or status == 401 else OpenCodeError
            raise error(f"OpenCode returned HTTP {status}")
        if stream and content_type != "text/event-stream":
            raise OpenCodeError("Expected an OpenCode event stream")

    @contextmanager
    def _http_request(self, method, path, body, headers, stream, deadline, *, read_body=False) -> Iterator[Iterator[bytes]]:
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
                yield _http_chunks(response) if stream or read_body else iter(())
        finally:
            connection.close()

    def _submit(self, session_id: str, text: str, inbox_id: str, metadata: dict, deadline: float, *, resume: bool) -> None:
        path = f"{self._sessions}/{quote(session_id, safe='')}/synthetic"
        body = {"id": inbox_id, "text": text, "metadata": metadata, "delivery": "queue", "resume": resume}
        with self._request("POST", path, deadline, body):
            pass

    @contextmanager
    def _stream(
        self, deadline: float, resume: bool | None = None, *, session_id: str | None = None
    ) -> Iterator[Iterator[tuple[str, dict]]]:
        target = self._session if session_id is None else session_id
        path = self._events
        if resume is not None:
            path = f"{path}?{'resume=true' if resume else 'resume=false'}"
        with self._request("GET", path, deadline, stream=True) as chunks:

            def correlated():
                previous = -1
                for event in _sse_events(chunks, deadline):
                    kind = event["type"]
                    durable, data = event.get("durable"), event.get("data")
                    relevant = kind in _CORRELATED
                    if not relevant and (not isinstance(durable, dict) or durable.get("aggregateID") != target):
                        continue
                    if not isinstance(durable, dict):
                        raise OpenCodeError("Missing OpenCode durable sequence")
                    aggregate, seq = durable.get("aggregateID"), durable.get("seq")
                    if relevant and (
                        not isinstance(aggregate, str) or not isinstance(data, dict) or data.get("sessionID") != aggregate
                    ):
                        raise OpenCodeError("Invalid OpenCode durable event")
                    if aggregate != target:
                        continue
                    if type(seq) is not int or seq <= previous:
                        raise OpenCodeError("Invalid OpenCode durable sequence")
                    previous = seq
                    if not relevant:
                        continue
                    if kind == _ENQUEUED and not isinstance(data.get("inboxID"), str):
                        raise OpenCodeError("Missing OpenCode inbox ID")
                    yield kind, data

            yield correlated()

    def _correlate(self, events: Iterator[tuple[str, dict]], inbox_id: str, attempt: str) -> str | None:
        enqueued = matched = False
        texts: list[str] = []
        parts: set[tuple[str, int]] = set()
        for kind, data in events:
            target = data.get("inboxID") == inbox_id
            if kind == _ENQUEUED:
                if not target:
                    continue
                item = data.get("item")
                payload = item.get("payload") if isinstance(item, dict) else None
                metadata = payload.get("metadata") if isinstance(payload, dict) else None
                if enqueued or not isinstance(metadata, dict) or metadata.get(_ATTEMPT) != attempt:
                    return None
                enqueued = True
            elif kind in _FAILED:
                if matched:
                    return None
            elif kind == _DELIVERED:
                if not target:
                    if matched:
                        return None
                    continue
                if not enqueued or matched:
                    return None
                matched = True
            elif kind in {_TEXT_STARTED, _TEXT}:
                if not matched:
                    continue
                if kind == _TEXT_STARTED:
                    continue
                message, ordinal, value = data.get("assistantMessageID"), data.get("ordinal"), data.get("text")
                if not isinstance(message, str) or type(ordinal) is not int or ordinal < 0 or not isinstance(value, str):
                    return None
                key = (message, ordinal)
                if key in parts:
                    return None
                parts.add(key)
                texts.append(value)
            elif kind == _SUCCEEDED:
                if not matched:
                    continue
                reply = "\n\n".join(texts)
                return reply if reply.strip() else None
        return None

    def queue(self, text: str, operation_id: str, metadata: dict) -> None:
        self._submit(self._session, text, f"msg_{operation_id}", metadata, monotonic() + _TIMEOUT, resume=False)

    def create_diagnostic_session(self, collaboration_id: int, directory: Path) -> str:
        if type(collaboration_id) is not int or collaboration_id < 1 or not directory.is_absolute():
            raise ValueError("Invalid diagnostic collaboration location or ID")
        location = {"directory": str(directory)}
        body = {
            "title": f"Slack diagnostics {collaboration_id}",
            "location": location,
            "permissions": [{"action": "*", "resource": "*", "effect": "deny"}],
        }
        return self._create_session(body, location, "Invalid diagnostic session response")

    def _create_session(self, body: dict, location: dict, error: str = "Invalid session response") -> str:
        data = bytearray()
        deadline = monotonic() + _TIMEOUT
        with self._request("POST", self._sessions, deadline, body, read_body=True) as chunks:
            for chunk in chunks:
                _remaining(deadline)
                if len(data) + len(chunk) > _SESSION_RESPONSE_LIMIT:
                    raise OpenCodeError(error)
                data.extend(chunk)
        try:
            session = json.loads(data)["data"]
            session_id = session["id"]
            if (
                _SESSION_ID.fullmatch(session_id) is None
                or session_id == self._session
                or session.get("parentID") is not None
                or session.get("location") != location
            ):
                raise ValueError
        except (ValueError, KeyError, TypeError, RecursionError):
            raise OpenCodeError(error) from None
        return session_id

    def _read_json(self, path: str, error: str, limit: int = _SESSION_RESPONSE_LIMIT) -> object:
        data = bytearray()
        deadline = monotonic() + _TIMEOUT
        with self._request("GET", path, deadline, read_body=True) as chunks:
            for chunk in chunks:
                _remaining(deadline)
                if len(data) + len(chunk) > limit:
                    raise OpenCodeError(error)
                data.extend(chunk)
        try:
            return json.loads(data)["data"]
        except (ValueError, KeyError, TypeError, RecursionError):
            raise OpenCodeError(error) from None

    def check_session(self, deadline: float) -> None:
        with self._request("GET", f"/api/session/{quote(self._session, safe='')}", deadline):
            pass

    def sessions(self) -> list[dict]:
        data = self._read_json(self._sessions, "Invalid OpenCode session list response")
        if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
            raise OpenCodeError("Invalid OpenCode session list response")
        return data

    def run(self, text: str, operation_id: str, metadata: dict) -> str | None:
        return self.reply(self._session, text, operation_id, metadata)

    def reply(self, session_id: str, text: str, operation_id: str, metadata: dict) -> str | None:
        if session_id != self._session and _SESSION_ID.fullmatch(session_id) is None:
            return None
        inbox_id = f"msg_{operation_id}"
        attempt = uuid4().hex
        deadline = monotonic() + (_TIMEOUT if self._run_timeout is None else self._run_timeout)
        try:
            with self._stream(deadline, resume=True, session_id=session_id) as events:
                self._submit(session_id, text, inbox_id, {**metadata, _ATTEMPT: attempt}, deadline, resume=True)
                return self._correlate(events, inbox_id, attempt)
        except (OpenCodeError, ValueError, TypeError):
            logger.warning("OpenCode run failed for %s", inbox_id, exc_info=True)
        return None

    def context(self, session_id: str) -> list[dict]:
        if _SESSION_ID.fullmatch(session_id) is None:
            raise OpenCodeError("Invalid OpenCode session ID")
        path = f"{self._sessions}/{quote(session_id, safe='')}/context"
        messages = self._read_json(path, "Invalid session context response", _CONTEXT_RESPONSE_LIMIT)
        if not isinstance(messages, list) or not all(isinstance(message, dict) for message in messages):
            raise OpenCodeError("Invalid session context response")
        return messages
