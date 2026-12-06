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


def _nonblank(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def classify(body: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str) -> Incoming | None:
    event = body.get("event")
    if not isinstance(event, dict) or event.get("type") != "message":
        return None

    workspace = body.get("team_id")
    channel = event.get("channel")
    ts = event.get("ts")
    if workspace != cfg.workspace_id or channel != cfg.channel_id or not _nonblank(ts):
        return None
    if not _nonblank(body.get("api_app_id")) or not (_nonblank(body.get("event_id")) or _nonblank(event.get("event_ts"))):
        return None

    subtype = event.get("subtype")
    if subtype not in (None, "bot_message"):
        return None
    if "bot_id" in event or subtype == "bot_message":
        if event.get("bot_id") == self_bot_id or event.get("user") == self_user_id:
            return None
        if event.get("app_id") != cfg.chatgpt_app_id:
            return None
        actor = "chatgpt"
    else:
        user = event.get("user")
        if user == self_user_id or user != cfg.owner_user_id:
            return None
        app_id = event.get("app_id")
        if app_id == cfg.chatgpt_app_id:
            actor = "chatgpt"
        elif app_id is None:
            actor = "owner"
        else:
            return None

    text = event.get("text")
    if not _nonblank(text):
        return None

    root_ts = event.get("thread_ts", ts)
    if not _nonblank(root_ts):
        return None

    if actor == "owner" and text == "continue":
        intent = "continue"
    elif self_user_id and f"<@{self_user_id}>" in text:
        intent = "wake"
    else:
        intent = "queue"

    return Incoming(f"{workspace}:{channel}:{ts}", root_ts, text, actor, intent, root_ts != ts)
