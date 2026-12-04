import re
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class BridgeConfig:
    workspace_id: str
    channel_id: str
    owner_user_id: str
    chatgpt_bot_id: str
    chatgpt_user_id: str
    session_id: str
    opencode_url: str
    state_path: Path
    control_socket: Path
    max_bot_turns: int


def _required_text(values: dict, field: str) -> str:
    value = values.get(field)
    if not isinstance(value, str) or not value.strip() or value != value.strip() or "\0" in value:
        raise ValueError(f"{field} must be a nonempty string without surrounding whitespace or NUL")
    if value.startswith("replace-with-"):
        raise ValueError(f"{field} must replace the example placeholder")
    return value


def _validated_url(url: str) -> str:
    try:
        parsed = urlsplit(url)
        valid = (
            parsed.scheme in ("http", "https")
            and bool(parsed.hostname)
            and parsed.username is None
            and parsed.password is None
            and (parsed.port is None or parsed.port > 0)
            and not any(char.isspace() or ord(char) < 32 for char in url)
            and "?" not in url
            and "#" not in url
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("opencode_url must be an absolute HTTP(S) base URL without credentials, query or fragment")
    return url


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
    if type(cap) is not int or cap <= 0:
        raise ValueError("max_bot_turns must be a positive integer")

    text = {field: _required_text(values, field) for field in sorted(config_fields - {"max_bot_turns"})}
    if not re.fullmatch(r"T[A-Z0-9]+", text["workspace_id"]):
        raise ValueError("workspace_id must be a Slack workspace ID")
    if not re.fullmatch(r"[CG][A-Z0-9]+", text["channel_id"]):
        raise ValueError("channel_id must be a Slack channel ID")
    if not re.fullmatch(r"B[A-Z0-9]+", text["chatgpt_bot_id"]):
        raise ValueError("chatgpt_bot_id must be a Slack bot ID")
    for field in ("owner_user_id", "chatgpt_user_id"):
        if not re.fullmatch(r"[UW][A-Z0-9]+", text[field]):
            raise ValueError(f"{field} must be a Slack user ID")

    state_path = path.parent / text["state_path"]
    control_socket = path.parent / text["control_socket"]

    return BridgeConfig(
        workspace_id=text["workspace_id"],
        channel_id=text["channel_id"],
        owner_user_id=text["owner_user_id"],
        chatgpt_bot_id=text["chatgpt_bot_id"],
        chatgpt_user_id=text["chatgpt_user_id"],
        session_id=text["session_id"],
        opencode_url=_validated_url(text["opencode_url"]),
        state_path=state_path,
        control_socket=control_socket,
        max_bot_turns=cap,
    )
