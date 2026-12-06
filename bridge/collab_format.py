import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from bridge.collab_commands import TEST_SCOPE, USER_ID

DIAGNOSTIC_LABELS = {
    "lens": "Lens read-only diagnostics",
    "litellm": "LiteLLM read-only diagnostics",
    "switchyard": "Switchyard read-only diagnostics",
    TEST_SCOPE: "Synthetic Lens fixture only",
}

MAX_COLLAB_MESSAGE_CHARS = 1500
_FENCE_OPEN = "```\n"
_FENCE_CLOSE = "\n```"
_TRUNCATED = "… [truncated]"
_SLACK_ESCAPES = str.maketrans({char: f"\\u{ord(char):04x}" for char in "<>&`"})


class CollabFormatError(ValueError):
    pass


@dataclass(frozen=True)
class CollabMessage:
    kind: Literal["request", "terminate"]
    session: int
    correlation: str
    exchange: int
    budget: int
    deadline: float
    diagnostics: tuple[str, ...]
    body: str


def _encode(payload: dict) -> str:
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).translate(_SLACK_ESCAPES)


def structured(message: CollabMessage) -> str:
    return _encode(
        {
            "opencode_collab": message.kind,
            "session": message.session,
            "correlation": message.correlation,
            "exchange": message.exchange,
            "budget": message.budget,
            "expires_at": datetime.fromtimestamp(message.deadline, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "scope": [DIAGNOSTIC_LABELS[name] for name in message.diagnostics],
            "read_only": True,
            "body": message.body,
        }
    )


def _decode(text: str, kind: str) -> dict:
    try:
        payload = json.loads(text)
        if (
            not isinstance(payload, dict)
            or payload.keys()
            != {
                "opencode_collab",
                "session",
                "correlation",
                "exchange",
                "budget",
                "expires_at",
                "scope",
                "read_only",
                "body",
            }
            or payload["opencode_collab"] != kind
            or type(payload["session"]) is not int
            or payload["session"] < 1
            or not isinstance(payload["correlation"], str)
            or (kind == "request" and not payload["correlation"])
            or type(payload["exchange"]) is not int
            or type(payload["budget"]) is not int
            or not (int(kind == "request") <= payload["exchange"] <= payload["budget"] and payload["budget"] > 0)
            or not isinstance(payload["scope"], list)
            or (kind == "request" and not payload["scope"])
            or any(label not in DIAGNOSTIC_LABELS.values() for label in payload["scope"])
            or payload["read_only"] is not True
            or not isinstance(payload["body"], str)
        ):
            raise ValueError
        datetime.strptime(payload["expires_at"], "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError) as error:
        raise CollabFormatError(f"Invalid collaboration {kind} envelope") from error
    return payload


def frame_delivery(key: str, text: str, chatgpt_user_id: str, limit: int) -> str:
    kind = {"envelope": "request", "terminal": "terminate"}.get(key.partition(":")[0])
    if kind is None:
        raise CollabFormatError("Unknown collaboration delivery type")
    if kind == "request" and USER_ID.fullmatch(chatgpt_user_id) is None:
        raise CollabFormatError("Invalid ChatGPT user ID")
    if text.endswith(_FENCE_CLOSE):
        text = text.removesuffix(_FENCE_CLOSE).rpartition("\n" + _FENCE_OPEN)[2]
    payload = _decode(text, kind)
    prefix = (f"<@{chatgpt_user_id}>\n" if kind == "request" else "") + _FENCE_OPEN
    available = limit - len(prefix) - len(_FENCE_CLOSE)
    body = payload["body"]
    if len(body) > available or len(_encode(payload)) > available:
        payload["body"] = _TRUNCATED
        if len(_encode(payload)) > available:
            raise CollabFormatError(f"Collaboration {kind} envelope cannot fit in {limit} characters")
        low, high = 0, min(len(body), available)
        while low < high:
            middle = (low + high + 1) // 2
            payload["body"] = body[:middle] + _TRUNCATED
            if len(_encode(payload)) <= available:
                low = middle
            else:
                high = middle - 1
        payload["body"] = body[:low] + _TRUNCATED
    encoded = _encode(payload)
    if _decode(encoded, kind) != payload:
        raise CollabFormatError(f"Collaboration {kind} envelope failed serialization validation")
    return prefix + encoded + _FENCE_CLOSE
