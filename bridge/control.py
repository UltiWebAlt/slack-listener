import json
import logging
import os
import re
import socket
import stat
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from bridge.service import Bridge
from bridge.state import Decision

logger = logging.getLogger(__name__)

MAX_REQUEST_BYTES = 256 * 1024
MAX_RESPONSE_BYTES = 8192
MAX_CHOICES = 100
READ_TIMEOUT_SECONDS = 2.0
WRITE_TIMEOUT_SECONDS = 2.0
THREAD_TS = re.compile(r"[0-9]{1,20}\.[0-9]{1,20}")
SESSION_ID = re.compile(r"ses_[A-Za-z0-9_-]{1,128}")
MESSAGE_ID = re.compile(r"msg_[A-Za-z0-9_-]{1,128}")
CODEX_SESSION_ID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}")
ERROR_RESPONSE = {"kind": "error", "root_ts": None, "choices": []}


@dataclass(frozen=True)
class Forward:
    session_id: str
    message_id: str
    text: str
    title: str | None = None


@dataclass(frozen=True)
class AgentForward:
    provider: str
    session_id: str
    turn_id: str
    text: str
    title: str | None = None


class ControlError(ValueError):
    pass


def _prepare_parent(path: Path) -> None:
    parent = path.parent
    created = not parent.exists()
    try:
        parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as error:
        raise ControlError("control socket directory cannot be created") from error
    if created:
        os.chmod(parent, 0o700)
    info = parent.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        raise ControlError("control socket directory must be owned by the current user")
    if stat.S_IMODE(info.st_mode) & 0o022:
        raise ControlError("control socket directory must not be writable by other users")


def _remove_stale_socket(path: Path) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
        raise ControlError("existing control socket path is not an owner-owned socket")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.settimeout(0.2)
        probe.connect(str(path))
    except OSError:
        path.unlink()
    else:
        raise ControlError("control socket is already in use")
    finally:
        probe.close()


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate key")
    return dict(pairs)


def _read_request(connection: socket.socket) -> tuple[str | None, Forward | AgentForward | None]:
    chunks = []
    total = 0
    while True:
        chunk = connection.recv(1024)
        if not chunk:
            break
        total += len(chunk)
        if total > MAX_REQUEST_BYTES:
            raise ControlError("request too large")
        chunks.append(chunk)
    if not chunks:
        raise ControlError("empty request")
    try:
        text = b"".join(chunks).decode("utf-8")
        payload = json.loads(text, object_pairs_hook=_unique_object)
    except (UnicodeDecodeError, ValueError):
        raise ControlError("invalid request") from None
    if not isinstance(payload, dict):
        raise ControlError("invalid request")
    keys = set(payload)
    if (
        keys
        in (
            {"provider", "session_id", "turn_id", "text"},
            {"provider", "session_id", "turn_id", "text", "title"},
            {"provider", "session_id", "turn_id", "text", "cwd"},
            {"provider", "session_id", "turn_id", "text", "title", "cwd"},
        )
        and isinstance(payload.get("provider"), str)
        and re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", payload["provider"])
    ):
        provider, session_id, turn_id, text, title = (
            payload["provider"],
            payload["session_id"],
            payload["turn_id"],
            payload["text"],
            payload.get("title"),
        )
        if not isinstance(session_id, str) or CODEX_SESSION_ID.fullmatch(session_id) is None:
            raise ControlError("invalid Codex session_id")
        if not isinstance(turn_id, str) or CODEX_SESSION_ID.fullmatch(turn_id) is None:
            raise ControlError("invalid Codex turn_id")
        if not isinstance(text, str) or not 1500 < len(text) <= 39000:
            raise ControlError("invalid forwarded text")
        if title is not None and (
            not isinstance(title, str) or not title.strip() or len(title) > 500 or any(c in title for c in "\r\n")
        ):
            raise ControlError("invalid title")
        session_id = str(uuid.UUID(session_id)) if CODEX_SESSION_ID.fullmatch(session_id) else session_id
        turn_id = str(uuid.UUID(turn_id)) if CODEX_SESSION_ID.fullmatch(turn_id) else turn_id
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,200}", session_id) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,200}", turn_id):
            raise ControlError("invalid agent session or turn id")
        return None, AgentForward(provider, session_id, turn_id, text, title)
    if keys == {"thread_ts"}:
        thread_ts = payload["thread_ts"]
        if thread_ts is None:
            return None, None
        if not isinstance(thread_ts, str) or THREAD_TS.fullmatch(thread_ts) is None:
            raise ControlError("invalid thread_ts")
        return thread_ts, None
    if keys in ({"text", "session_id", "message_id"}, {"text", "session_id", "message_id", "title"}):
        text, session_id, message_id = payload["text"], payload["session_id"], payload["message_id"]
        title = payload.get("title")
        if title is not None and (
            not isinstance(title, str) or not title.strip() or len(title) > 500 or any(c in title for c in "\r\n")
        ):
            raise ControlError("invalid title")
        if not isinstance(text, str) or not 1500 < len(text) <= 39000:
            raise ControlError("invalid forwarded text")
        if not isinstance(session_id, str) or SESSION_ID.fullmatch(session_id) is None:
            raise ControlError("invalid session_id")
        if not isinstance(message_id, str) or MESSAGE_ID.fullmatch(message_id) is None:
            raise ControlError("invalid message_id")
        return None, Forward(session_id, message_id, text, title)
    raise ControlError("invalid request")


def _valid_thread_ts(value: object) -> bool:
    return isinstance(value, str) and THREAD_TS.fullmatch(value) is not None


def _response_for(decision: Decision) -> dict[str, Any]:
    if decision.kind == "run":
        if not _valid_thread_ts(decision.root_ts):
            raise ControlError("run decision has no valid root")
        return {"kind": "run", "root_ts": decision.root_ts, "choices": []}
    if decision.kind == "none":
        root_ts = decision.root_ts if _valid_thread_ts(decision.root_ts) else None
        return {"kind": "none", "root_ts": root_ts, "choices": []}
    if decision.kind == "choose":
        choices = list(decision.choices)
        if not choices or len(choices) > MAX_CHOICES or not all(_valid_thread_ts(choice) for choice in choices):
            raise ControlError("choose decision has invalid choices")
        return {"kind": "choose", "root_ts": None, "choices": choices}
    raise ControlError("unexpected decision")


def _encode(response: dict[str, Any]) -> bytes:
    try:
        encoded = json.dumps(response, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    except (TypeError, ValueError):
        encoded = json.dumps(ERROR_RESPONSE, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_RESPONSE_BYTES:
        encoded = json.dumps(ERROR_RESPONSE, separators=(",", ":")).encode("utf-8")
    return encoded


def _handle(connection: socket.socket, bridge: Bridge) -> None:
    try:
        connection.settimeout(READ_TIMEOUT_SECONDS)
        thread_ts, link = _read_request(connection)
        if link is not None:
            if isinstance(link, AgentForward):
                root = bridge.forward_agent(link.provider, link.session_id, link.turn_id, link.text, link.title)
                kind = "codex_forwarded"
            else:
                root = bridge.forward(link.session_id, link.message_id, link.text, link.title)
                kind = "forwarded"
            if root is not None:
                logger.info("forwarded a long reply to thread %s", root)
            response = {"ok": root is not None, "root_ts": root, "kind": kind}
        else:
            response = _response_for(bridge.continue_thread(thread_ts))
    except ControlError:
        response = ERROR_RESPONSE
    except Exception:  # noqa: BLE001
        logger.warning("control request failed")
        response = ERROR_RESPONSE
    try:
        connection.settimeout(WRITE_TIMEOUT_SECONDS)
        connection.sendall(_encode(response))
    except OSError:
        pass


def _serve(listener: socket.socket, bridge: Bridge, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            connection, _ = listener.accept()
        except TimeoutError:
            continue
        except OSError:
            break
        try:
            _handle(connection, bridge)
        except Exception:  # noqa: BLE001
            logger.warning("control connection failed")
        finally:
            connection.close()


@contextmanager
def serve_control(socket_path: Path, bridge: Bridge) -> Iterator[None]:
    path = Path(socket_path)
    _prepare_parent(path)
    _remove_stale_socket(path)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    bound = False
    inode = None
    try:
        previous_umask = os.umask(0o177)
        try:
            listener.bind(str(path))
            bound = True
        finally:
            os.umask(previous_umask)
        inode = path.stat().st_ino
        os.chmod(path, 0o600)
        listener.listen(8)
        listener.settimeout(0.25)
        stop = threading.Event()
        thread = threading.Thread(target=_serve, args=(listener, bridge, stop), name="slack-bridge-control", daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            listener.close()
            thread.join(timeout=5.0)
    finally:
        listener.close()
        if bound and inode is not None:
            try:
                if path.lstat().st_ino == inode:
                    path.unlink()
            except FileNotFoundError:
                pass
