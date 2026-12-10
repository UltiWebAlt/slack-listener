import re
from collections.abc import Callable
from time import time
from typing import Protocol

from bridge.routing_usage import bounds

_COMMAND = re.compile(
    r"(?:(?:<@[UW][A-Z0-9]+>[ \t]+)*collab start[ \t]+)?"
    r"(?:lens trace (?P<trace_id>(?-i:[0-9a-f]{32}))|(?P<models>litellm models)|"
    r"litellm coding-router (?P<cutover>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}Z) (?P<minutes>[0-9]{1,3})m)",
    re.IGNORECASE | re.ASCII,
)
_MAX_TASK_CHARS = 128


class DiagnosticDenied(ValueError):
    pass


class DiagnosticReadOperations(Protocol):
    def lens_span_count(self, trace_id: str, *, deadline: float) -> int: ...
    def litellm_model_count(self, *, deadline: float) -> int: ...
    def coding_router_usage(self, interval, *, deadline: float) -> str: ...


class DiagnosticExecutor:
    def __init__(self, session_factory: Callable[[int], str], reads: DiagnosticReadOperations):
        self._session_factory = session_factory
        self._reads = reads

    def create_session(self, collaboration_id: int) -> str:
        return self._session_factory(collaboration_id)

    def run(self, session_id: str, text: str, operation_id: str, *, scope: tuple[str, ...], deadline: float) -> str:
        if not session_id or not operation_id or not time() < deadline or len(text) > _MAX_TASK_CHARS:
            raise DiagnosticDenied("Diagnostic execution is unauthorized")
        match = _COMMAND.fullmatch(text)
        if match is None:
            raise DiagnosticDenied("Diagnostic operation is not allowed")
        trace_id = match["trace_id"]
        if trace_id is not None and "lens" in scope:
            count = self._reads.lens_span_count(trace_id, deadline=deadline)
            return f"Lens trace ID {trace_id}, span count {count}."
        if match["models"] is not None and "litellm" in scope:
            count = self._reads.litellm_model_count(deadline=deadline)
            return f"LiteLLM visible model count {count}."
        if match["cutover"] is not None and "litellm" in scope:
            try:
                interval = bounds(match["cutover"].upper(), int(match["minutes"]))
            except (ValueError, OverflowError) as exc:
                raise DiagnosticDenied("Invalid coding-router comparison window") from exc
            return self._reads.coding_router_usage(interval, deadline=deadline)
        raise DiagnosticDenied("Diagnostic operation is outside the authorized scope")
