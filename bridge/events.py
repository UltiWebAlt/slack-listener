from dataclasses import dataclass
from typing import Literal

from bridge.config import BridgeConfig


@dataclass(frozen=True)
class Incoming:
    key: str
    root_ts: str
    text: str
    actor: Literal["owner", "chatgpt"]
    intent: Literal["queue", "wake", "continue"]
    in_thread: bool
    source: Literal["event", "poll"] = "event"
    app_id: str | None = None
    user_id: str | None = None
    correlation: str | None = None
    channel: str | None = None

    @property
    def key_ts(self) -> str:
        # Support keys formatted as "event-<ts>" in tests or "<workspace>:<channel>:<ts>" in production
        if "-" in self.key:
            return self.key.split("-")[-1]
        return self.key.rsplit(":", 1)[-1]

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Incoming):
            return NotImplemented
        identity = (
            self.key,
            self.root_ts,
            self.text,
            self.actor,
            self.intent,
            self.in_thread,
            self.source,
            self.app_id,
        )
        return identity == (
            other.key,
            other.root_ts,
            other.text,
            other.actor,
            other.intent,
            other.in_thread,
            other.source,
            other.app_id,
        )

    def __hash__(self) -> int:
        return hash((self.key, self.root_ts, self.text, self.actor, self.intent, self.in_thread, self.source, self.app_id))


def _nonblank(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _accepted_channel(event: dict, cfg: BridgeConfig) -> bool:
    if event.get("channel") == cfg.channel_id:
        return True
    return _owner_direct_message(event, cfg)


def _owner_direct_message(event: dict, cfg: BridgeConfig) -> bool:
    return event.get("channel_type") == "im" and not event.get("bot_id") and event.get("user") == cfg.owner_user_id


def _actor(event: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str) -> Literal["owner", "chatgpt"] | None:
    if event.get("bot_id") == self_bot_id or event.get("user") == self_user_id:
        return None
    app_id = event.get("app_id")
    if app_id is None:
        if "bot_id" in event or event.get("subtype") == "bot_message":
            return None
        if event.get("user") != cfg.owner_user_id:
            return None
        return "owner"
    if app_id == cfg.chatgpt_app_id:
        return "chatgpt"
    return None


def _shape(event: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str, *, source: str) -> Incoming | None:
    channel = event.get("channel")
    ts = event.get("ts")
    if not _nonblank(ts) or not _accepted_channel(event, cfg):
        return None
    if event.get("type") != "message":
        return None
    if event.get("subtype") not in (None, "bot_message"):
        return None

    actor = _actor(event, cfg, self_user_id, self_bot_id)
    if actor is None:
        return None

    text = event.get("text")
    if not _nonblank(text):
        return None

    root_ts = event.get("thread_ts", ts)
    if not _nonblank(root_ts):
        return None

    if actor == "owner" and text == "continue":
        intent = "continue"
    elif (self_user_id and f"<@{self_user_id}>" in text) or _owner_direct_message(event, cfg):
        intent = "wake"
    else:
        intent = "queue"

    return Incoming(
        f"{cfg.workspace_id}:{channel}:{ts}",
        root_ts,
        text,
        actor,
        intent,
        root_ts != ts,
        source,
        event.get("app_id"),
        event.get("user"),
        channel=channel,
    )


def classify(body: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str) -> Incoming | None:
    event = body.get("event")
    if not isinstance(event, dict) or event.get("type") != "message":
        return None
    if body.get("team_id") != cfg.workspace_id:
        return None
    if not _nonblank(body.get("api_app_id")):
        return None
    if not (_nonblank(body.get("event_id")) or _nonblank(event.get("event_ts"))):
        return None
    return _shape(event, cfg, self_user_id, self_bot_id, source="event")


def classify_polled(message: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str) -> Incoming | None:
    if not isinstance(message, dict):
        return None
    return _shape(message, cfg, self_user_id, self_bot_id, source="poll")
