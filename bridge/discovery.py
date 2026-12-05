import json
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from bridge.opencode import OpenCodeError


@dataclass(frozen=True)
class Service:
    url: str
    password: str


def _valid_url(url: object) -> bool:
    if not isinstance(url, str):
        return False
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme in {"http", "https"}
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
        and port != 0
        and not any(char.isspace() or ord(char) < 32 for char in url)
        and "?" not in url
        and "#" not in url
    )


def discover(path: Path) -> Service:
    path = path.expanduser()
    try:
        values = json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise OpenCodeError("Unable to read OpenCode service discovery") from None
    if not isinstance(values, dict):
        raise OpenCodeError("Invalid OpenCode service discovery")
    url, password = values.get("url"), values.get("password")
    if not _valid_url(url) or not isinstance(password, str) or not password:
        raise OpenCodeError("Invalid OpenCode service discovery")
    return Service(url=url, password=password)
