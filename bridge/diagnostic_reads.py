import http.client
import json
import re
import socket
import time
from io import BufferedReader
from typing import Any
from urllib.parse import urlencode

from bridge.opencode import _DeadlineReader, _remaining
from bridge.routing_usage import MAX_PAGES, MODEL_GROUP, PAGE_SIZE, query_range, summarize

_TRACE_ID = re.compile(r"^[0-9a-fA-F]{32}$")
_MAX_RESPONSE_BYTES = 256 * 1024
_MAX_USAGE_PAGE_BYTES = 16 * 1024 * 1024
_MAX_REQUEST_SECONDS = 5.0
_CHUNK_BYTES = 8192


class DiagnosticReadError(RuntimeError):
    pass


class DiagnosticReads:
    def __init__(self, lens_token: str | None, litellm_token: str | None, usage_token: str | None = None):
        self._lens_token = _credential(lens_token)
        self._litellm_token = _credential(litellm_token)
        self._usage_token = _credential(usage_token)

    def lens_span_count(self, trace_id: str, *, deadline: float) -> int:
        if self._lens_token is None:
            raise DiagnosticReadError("Lens diagnostic credential is unavailable")
        if not isinstance(trace_id, str) or _TRACE_ID.fullmatch(trace_id) is None:
            raise DiagnosticReadError("Lens trace ID is invalid")
        payload = self._get_json(
            4318,
            f"/v1/traces/{trace_id.lower()}",
            self._lens_token,
            deadline=deadline,
        )
        summary = payload.get("summary") if isinstance(payload, dict) else None
        span_count = summary.get("span_count") if isinstance(summary, dict) else None
        if type(span_count) is not int or span_count < 0:
            raise DiagnosticReadError("Lens response has an invalid summary")
        returned_id = summary.get("trace_id")
        if not isinstance(returned_id, str) or returned_id.lower() != trace_id.lower():
            raise DiagnosticReadError("Lens response trace ID does not match the request")
        return span_count

    def litellm_model_count(self, *, deadline: float) -> int:
        if self._litellm_token is None:
            raise DiagnosticReadError("LiteLLM diagnostic credential is unavailable")
        payload = self._get_json(4000, "/v1/models", self._litellm_token, deadline=deadline)
        models = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(models, list) or any(
            not isinstance(model, dict) or not isinstance(model.get("id"), str) for model in models
        ):
            raise DiagnosticReadError("LiteLLM response has an invalid model list")
        return len(models)

    def coding_router_usage(self, interval, *, deadline: float) -> str:
        if self._usage_token is None:
            raise DiagnosticReadError("LiteLLM spend-log diagnostic credential is unavailable")
        try:
            start_date, end_date = query_range(interval)
        except OverflowError as exc:
            raise DiagnosticReadError("Invalid coding-router date range") from exc
        rows = []
        deadline = min(deadline, time.time() + 25)
        expected_pages = None
        for page in range(1, MAX_PAGES + 1):
            query = urlencode(
                {
                    "start_date": start_date,
                    "end_date": end_date,
                    "model_group": MODEL_GROUP,
                    "page_size": PAGE_SIZE,
                    "page": page,
                    "sort_by": "startTime",
                    "sort_order": "asc",
                }
            )
            payload = self._get_json(4000, f"/spend/logs/v2?{query}", self._usage_token, deadline=deadline)
            if not isinstance(payload, dict) or not isinstance(data := payload.get("data"), list):
                raise DiagnosticReadError("Invalid LiteLLM spend-log response")
            pages = payload.get("total_pages")
            if type(pages) is not int or not 0 <= pages <= MAX_PAGES or payload.get("total_is_capped"):
                raise DiagnosticReadError("LiteLLM spend-log result exceeds report limits")
            if expected_pages is not None and pages != expected_pages:
                raise DiagnosticReadError("LiteLLM spend logs changed during pagination")
            expected_pages = pages
            if len(data) > PAGE_SIZE or (page < pages and len(data) != PAGE_SIZE):
                raise DiagnosticReadError("Invalid LiteLLM spend-log page")
            rows.extend(r for r in data if isinstance(r, dict))
            if page >= pages:
                return summarize(rows, interval)
        raise DiagnosticReadError("LiteLLM spend-log report was incomplete")

    def _get_json(self, port: int, path: str, token: str, *, deadline: float) -> Any:
        is_usage = (
            port == 4000
            and re.fullmatch(
                rf"/spend/logs/v2\?start_date=[0-9-]{{10}}&end_date=[0-9-]{{10}}&model_group={MODEL_GROUP}"
                rf"&page_size={PAGE_SIZE}&page=[1-9][0-9]?&sort_by=startTime&sort_order=asc",
                path,
            )
            is not None
        )
        max_bytes = _MAX_USAGE_PAGE_BYTES if is_usage else _MAX_RESPONSE_BYTES
        allowed_route = (port == 4000 and path == "/v1/models") or (
            port == 4318 and re.fullmatch(r"/v1/traces/[0-9a-f]{32}", path) is not None
        )
        if not allowed_route and not is_usage:
            raise DiagnosticReadError("Diagnostic route is not allowed")
        remaining = deadline - time.time()
        if remaining <= 0:
            raise DiagnosticReadError("Diagnostic request deadline expired")
        request_deadline = time.monotonic() + min(_MAX_REQUEST_SECONDS, remaining)
        connection = http.client.HTTPConnection(
            "127.0.0.1",
            port,
            timeout=_remaining(request_deadline),
        )

        def connect(address, _timeout, _source_address):
            if address != ("127.0.0.1", port):
                raise OSError("Diagnostic route is not allowed")
            return _connect_local(port, request_deadline)

        def response_factory(sock, *args, **kwargs):
            response = http.client.HTTPResponse(sock, *args, **kwargs)
            response.fp.close()
            response.fp = BufferedReader(_DeadlineReader(sock.makefile("rb", buffering=0), sock, request_deadline))
            return response

        def send_with_deadline(data):
            sock = connection.sock
            view = memoryview(data)
            while view:
                sock.settimeout(_remaining(request_deadline))
                written = sock.send(view)
                if written <= 0:
                    raise OSError("Diagnostic send made no progress")
                view = view[written:]
            _remaining(request_deadline)

        connection._create_connection = connect
        connection.response_class = response_factory
        connection.send = send_with_deadline
        try:
            connection.connect()
            _remaining(request_deadline)
            connection.request(
                "GET",
                path,
                headers={
                    "Accept": "application/json",
                    "Authorization": f"Bearer {token}",
                    "Connection": "close",
                },
            )
            with connection.getresponse() as response:
                _remaining(request_deadline)
                if response.status != 200:
                    raise DiagnosticReadError(f"Diagnostic endpoint returned HTTP {response.status}")
                content_type = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
                if content_type != "application/json":
                    raise DiagnosticReadError("Diagnostic endpoint returned an invalid content type")
                content_length = response.getheader("Content-Length", None)
                if content_length is not None:
                    declared_size = _content_length(content_length)
                    if declared_size < 0 or declared_size > max_bytes:
                        raise DiagnosticReadError("Diagnostic response exceeded the size limit")

                content = bytearray()
                while len(content) <= max_bytes:
                    _remaining(request_deadline)
                    chunk = response.read(min(_CHUNK_BYTES, max_bytes + 1 - len(content)))
                    if not chunk:
                        break
                    content.extend(chunk)
                _remaining(request_deadline)
                if len(content) > max_bytes:
                    raise DiagnosticReadError("Diagnostic response exceeded the size limit")
                if response.length not in (None, 0):
                    raise DiagnosticReadError("Diagnostic response was truncated")
                return _parse_json(content)
        except DiagnosticReadError:
            raise
        except (OSError, http.client.HTTPException, TimeoutError, OverflowError):
            pass
        finally:
            connection.close()
        if time.monotonic() >= request_deadline:
            raise DiagnosticReadError("Diagnostic request deadline expired")
        raise DiagnosticReadError("Diagnostic endpoint request failed")


def _content_length(text: str) -> int:
    try:
        return int(text)
    except ValueError:
        pass
    raise DiagnosticReadError("Diagnostic endpoint returned an invalid content length")


def _parse_json(content: bytearray) -> Any:
    try:
        return json.loads(content)
    except (UnicodeDecodeError, ValueError, RecursionError):
        pass
    raise DiagnosticReadError("Diagnostic endpoint returned invalid JSON")


def _credential(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not 1 <= len(value) <= 4096:
        raise ValueError("Diagnostic credentials must be a nonempty string")
    if any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError("Diagnostic credentials contain invalid characters")
    return value


def _connect_local(port: int, deadline: float) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.settimeout(_remaining(deadline))
        sock.connect(("127.0.0.1", port))
        return sock
    except OSError:
        sock.close()
        raise
