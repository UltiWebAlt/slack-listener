import re
from dataclasses import dataclass
from typing import Literal

USER_ID = re.compile(r"^[UW][A-Z0-9]+$")
TS = re.compile(r"^[0-9]{1,20}\.[0-9]{1,20}$")


@dataclass(frozen=True)
class Start:
    owners: tuple[str, ...]
    scope: tuple[str, ...]
    excluded: tuple[str, ...]
    exchanges: int
    minutes: int


@dataclass(frozen=True)
class Response:
    intent: Literal["answer", "terminate"]
    body: str


_SIZE = re.compile(r"\b(One|Two|Three|Four|Five|Six|Seven|Eight|Nine|Ten)\s+exchanges?\b", re.IGNORECASE)
_NUMBER = re.compile(r"\b(\d+)\s+exchanges?\b", re.IGNORECASE)
_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10}
_TERMINATE = re.compile(r"^\s*collab\s+terminate\b", re.IGNORECASE)


def _strip_markup(text: str) -> str:
    return re.sub(r"<@[UW][A-Z0-9]+>", " ", re.sub(r"[`*_~]", " ", text))


def parse_start(text: str) -> Start | None:
    from bridge.collab import diagnostics

    owners = _owners(text)
    plain = _strip_markup(text)
    covered = diagnostics(text)
    if covered is None:
        return None
    return Start(owners, covered.covering, covered.excluded, _exchanges(plain), 5)


def _owners(text: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(re.findall(r"<@([UW][A-Z0-9]+)>", text)))


def _exchanges(text: str) -> int:
    if match := _NUMBER.search(text):
        return max(1, min(int(match.group(1)), 5))
    if match := _SIZE.search(text):
        return _WORDS[match.group(1).lower()]
    return 5


def parse_response(text: str) -> Response | None:
    if _TERMINATE.match(_strip_markup(text)):
        return Response("terminate", text)
    return Response("answer", text)


def response_text(correlation: str, intent: str, body: str) -> str:
    if USER_ID.fullmatch(correlation) is None or TS.fullmatch(body) is None:
        raise ValueError("response requires a Slack user ID and the message timestamp it replies to")
    return f"collab {intent}\ncorrelation: {correlation}\nbody: {body}"
