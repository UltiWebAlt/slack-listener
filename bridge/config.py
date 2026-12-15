import re
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path

from bridge.collab_format import MAX_COLLAB_MESSAGE_CHARS


@dataclass(frozen=True)
class BridgeConfig:
    workspace_id: str
    channel_id: str
    owner_user_id: str
    chatgpt_app_id: str
    chatgpt_user_id: str
    session_id: str
    service_file: Path
    state_path: Path
    control_socket: Path
    max_bot_turns: int
    polling_interval_seconds: int = 5
    delegated_app_ids: tuple[str, ...] = ()
    collab_enabled: bool = False
    collab_message_limit: int = MAX_COLLAB_MESSAGE_CHARS
    thread_relay: bool = True
    codex_relay: bool = False
    agent_relay_providers: tuple[str, ...] = ()

    @property
    def enabled_agent_providers(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(self.agent_relay_providers + (("codex",) if self.codex_relay else ())))


def _required_text(values: dict, field: str) -> str:
    value = values.get(field)
    if not isinstance(value, str) or not value.strip() or value != value.strip() or "\0" in value:
        raise ValueError(f"{field} must be a nonempty string without surrounding whitespace or NUL")
    if value.startswith("replace-with-"):
        raise ValueError(f"{field} must replace the example placeholder")
    return value


def load_config(path: Path) -> BridgeConfig:
    with path.open("rb") as file:
        try:
            values = tomllib.load(file)
        except (tomllib.TOMLDecodeError, UnicodeDecodeError):
            raise ValueError("bridge config must be valid UTF-8 TOML") from None

    config_fields = {field.name for field in fields(BridgeConfig)}
    if values.keys() - config_fields:
        raise ValueError("bridge config contains unknown fields")

    cap = values.get("max_bot_turns")
    delegated = values.get("delegated_app_ids", ())
    poll_interval = values.get("polling_interval_seconds", 5)
    collab_enabled = values.get("collab_enabled", False)
    message_limit = values.get("collab_message_limit", MAX_COLLAB_MESSAGE_CHARS)
    thread_relay = values.get("thread_relay", True)
    codex_relay = values.get("codex_relay", False)
    providers = values.get("agent_relay_providers", ())
    if type(cap) is not int or cap <= 0:
        raise ValueError("max_bot_turns must be a positive integer")
    if type(collab_enabled) is not bool:
        raise ValueError("collab_enabled must be a boolean")
    if type(message_limit) is not int or not 1 <= message_limit <= MAX_COLLAB_MESSAGE_CHARS:
        raise ValueError(f"collab_message_limit must be an integer from 1 to {MAX_COLLAB_MESSAGE_CHARS}")
    if type(thread_relay) is not bool:
        raise ValueError("thread_relay must be a boolean")
    if type(codex_relay) is not bool:
        raise ValueError("codex_relay must be a boolean")
    if (
        not isinstance(providers, (list, tuple))
        or not all(isinstance(item, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", item) for item in providers)
        or len(set(providers)) != len(providers)
    ):
        raise ValueError("agent_relay_providers must contain unique provider names")
    providers = tuple(providers) + (("codex",) if codex_relay and "codex" not in providers else ())
    if type(poll_interval) is not int or poll_interval <= 0:
        raise ValueError("polling_interval_seconds must be a positive integer")
    text = {
        field: _required_text(values, field)
        for field in sorted(
            config_fields
            - {
                "max_bot_turns",
                "polling_interval_seconds",
                "delegated_app_ids",
                "collab_enabled",
                "collab_message_limit",
                "thread_relay",
                "codex_relay",
                "agent_relay_providers",
            }
        )
    }
    if not re.fullmatch(r"T[A-Z0-9]+", text["workspace_id"]):
        raise ValueError("workspace_id must be a Slack workspace ID")
    if not re.fullmatch(r"[CG][A-Z0-9]+", text["channel_id"]):
        raise ValueError("channel_id must be a Slack channel ID")
    if not re.fullmatch(r"A[A-Z0-9]+", text["chatgpt_app_id"]):
        raise ValueError("chatgpt_app_id must be a Slack app ID")
    # Validate delegated app IDs if any
    if delegated:
        if not isinstance(delegated, (list, tuple)):
            raise ValueError("delegated_app_ids must be a list or tuple of strings")
        for app in delegated:
            if not isinstance(app, str) or not re.fullmatch(r"A[A-Z0-9]+", app):
                raise ValueError(f"delegated_app_id '{app}' must be a Slack app ID")
    for field in ("owner_user_id", "chatgpt_user_id"):
        if not re.fullmatch(r"[UW][A-Z0-9]+", text[field]):
            raise ValueError(f"{field} must be a Slack user ID")

    state_path = path.parent / text["state_path"]
    control_socket = path.parent / text["control_socket"]
    service_file = Path(text["service_file"]).expanduser()
    if not service_file.is_absolute():
        service_file = path.parent / service_file

    return BridgeConfig(
        workspace_id=text["workspace_id"],
        channel_id=text["channel_id"],
        owner_user_id=text["owner_user_id"],
        chatgpt_app_id=text["chatgpt_app_id"],
        chatgpt_user_id=text["chatgpt_user_id"],
        session_id=text["session_id"],
        service_file=service_file,
        state_path=state_path,
        control_socket=control_socket,
        max_bot_turns=cap,
        delegated_app_ids=tuple(delegated),
        polling_interval_seconds=poll_interval,
        collab_enabled=collab_enabled,
        collab_message_limit=message_limit,
        thread_relay=thread_relay,
        codex_relay=codex_relay,
        agent_relay_providers=providers,
    )
