import json
from dataclasses import dataclass
from typing import Literal, Protocol

DIAGNOSTIC_LABELS = {
    "lens": "Lens read-only diagnostics",
    "litellm": "LiteLLM read-only diagnostics",
    "switchyard": "Switchyard read-only diagnostics",
}

DISPLAY_HEADERS = {
    "request": "collab request",
    "ack": "collab acknowledge",
    "terminate": "collab terminate",
    "error": "collab error",
}


@dataclass(frozen=True)
class CollabMessage:
    kind: Literal["request", "ack", "terminate", "error"]
    correlation: str
    exchange: int
    budget: int
    deadline: float
    diagnostics: tuple[str, ...]
    body: str


def _iso(timestamp: float) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(timestamp, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def structured(message: CollabMessage) -> str:
    return json.dumps(
        {
            "opencode_collab": message.kind,
            "correlation": message.correlation,
            "exchange": message.exchange,
            "budget": message.budget,
            "expires_at": _iso(message.deadline),
            "scope": [DIAGNOSTIC_LABELS[name] for name in message.diagnostics],
            "read_only": True,
            "body": message.body,
        },
        indent=2,
    )


def display(message: CollabMessage) -> str:
    lines = [DISPLAY_HEADERS[message.kind]]
    if message.kind != "terminate":
        lines.append(f"exchange {message.exchange}/{message.budget}")
        lines.append(f"scope: {', '.join(DIAGNOSTIC_LABELS[name] for name in message.diagnostics)}")
        lines.append(f"expires: {_iso(message.deadline)}")
    if message.body:
        lines.append(message.body)
    return "\n".join(lines)


def render(message: CollabMessage) -> str:
    return f"{display(message)}\n\n```\n{structured(message)}\n```"


class MessageParser(Protocol):
    def parse(self, text: str) -> CollabMessage | None: ...


@dataclass(frozen=True)
class FencedJsonParser:
    def parse(self, text: str) -> CollabMessage | None:
        opening = text.find("```")
        if opening < 0:
            return None
        start = text.find("\n", opening)
        closing = text.find("```", start + 1) if start >= 0 else -1
        if start < 0 or closing < 0:
            return None
        block = text[start + 1 : closing].strip()
        if block.startswith("json"):
            block = block[4:].lstrip()
        try:
            payload = json.loads(block)
        except ValueError:
            return None
        if not isinstance(payload, dict) or "opencode_collab" not in payload:
            return None
        return payload
