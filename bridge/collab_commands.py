import re
from dataclasses import dataclass
from typing import Literal

USER_ID = re.compile(r"^[UW][A-Z0-9]+$")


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
    session: int
    correlation: str
    body: str


_SIZE = re.compile(r"\b(One|Two|Three|Four|Five|Six|Seven|Eight|Nine|Ten)\s+exchanges?\b", re.IGNORECASE)
_NUMBER = re.compile(r"\b(\d+)\s+exchanges?\b", re.IGNORECASE)
_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10}
_RESPONSE = re.compile(
    r"\Acollab (answer|terminate)\n"
    r"session: ([1-9][0-9]{0,18})\ncorrelation: ([0-9a-f]{16})\nbody:\n([\s\S]*)\Z"
)
_START = re.compile(r"^\s*collab\s+start\b", re.IGNORECASE)
TEST_COMMAND = "collab test"
TEST_SCOPE = "lens_fixture"
TEST_QUESTION = (
    "Synthetic Lens fixture. Trace ID 4bf92f3577b34da6a3ce929d0e0e4736 has 7 spans. "
    "Using only this fixture and no tools, how many spans does the synthetic Lens trace contain? "
    "Reply in this thread using these lines:\ncollab answer\nsession: <session from this request>\n"
    "correlation: <correlation from this request>\nbody:\n<answer mentioning Lens>"
)


def _strip_markup(text: str) -> str:
    return re.sub(r"<@[UW][A-Z0-9]+>", " ", re.sub(r"[`*_~]", " ", text))


def parse_start(text: str) -> Start | None:
    from bridge.collab import diagnostics

    if _START.match(_strip_markup(text)) is None:
        return None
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
    match = _RESPONSE.fullmatch(text)
    if match is None:
        return None
    intent, session, correlation, body = match.groups()
    if re.search(r"(?m)^(?:session|correlation|body):", body):
        return None
    if intent == "answer" and not body.strip():
        return None
    return Response(intent, int(session), correlation, body)


def response_text(session: int, correlation: str, intent: str, body: str) -> str:
    if not 1 <= session <= 999_999_999_999_999_999 or re.fullmatch(r"[0-9a-f]{16}", correlation) is None:
        raise ValueError("response requires a positive session ID and a collaboration correlation ID")
    if intent not in ("answer", "terminate") or (intent == "answer" and not body.strip()):
        raise ValueError("response requires an answer or terminate intent and a nonempty answer body")
    return f"collab {intent}\nsession: {session}\ncorrelation: {correlation}\nbody:\n{body}"
