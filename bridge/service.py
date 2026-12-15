import logging
import os
import re
from collections.abc import Callable
from contextlib import suppress
from hashlib import sha256
from threading import Event, Lock, Thread
from typing import Any, Protocol

from bridge.collab_commands import TEST_COMMAND
from bridge.collab_format import frame_delivery
from bridge.config import BridgeConfig
from bridge.diagnostic_executor import DiagnosticDenied
from bridge.diagnostic_reads import DiagnosticReadError
from bridge.events import Incoming, classify, classify_polled
from bridge.history import HistoryPoller, SlackMessage
from bridge.opencode import OpenCodeClient
from bridge.state import Decision, State

logger = logging.getLogger(__name__)

PostReply = Callable[[str, str, str], None]

_CONTINUE_TEXT = "continue"
_NO_PAUSED = "No paused threads to continue."
_CHOOSE_PROMPT = "Multiple threads are paused. Continue one by thread ID:\n{choices}"
_AUTORESUME_SECONDS = 10.0

_COLLAB_UNAVAILABLE = "Collaboration is disabled because restricted OpenCode execution is unavailable."
_COLLAB_COMMAND = re.compile(r"^\s*(?:<@[UW][A-Z0-9]+>\s*)*collab\s+(start|answer|terminate|test)\b", re.IGNORECASE)


class RestrictedCollaborationExecutor(Protocol):
    def create_session(self, collaboration_id: int) -> str: ...

    def run(
        self, session_id: str, text: str, operation_id: str, *, scope: tuple[str, ...], deadline: float
    ) -> str | None: ...


def _escape_slack_markup(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


SLACK_MESSAGE_CHARS = 3900


def split_slack_text(text: str, limit: int = SLACK_MESSAGE_CHARS) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts: list[str] = []
    remaining = text
    while len(remaining) > limit:
        cut = remaining.rfind("\n", 0, limit)
        cut = cut + 1 if cut > 0 else limit
        parts.append(remaining[:cut])
        remaining = remaining[cut:]
    if remaining:
        parts.append(remaining)
    return parts


def last_assistant_message(context: list[dict]) -> tuple[str, str] | None:
    if not context:
        return None
    last = context[-1]
    if last.get("type") != "idle" or last.get("outcome") != "succeeded":
        return None
    for message in reversed(context[:-1]):
        if message.get("type") != "assistant":
            continue
        content = message.get("content")
        if not isinstance(content, list):
            return None
        text = "\n".join(part.get("text", "") for part in content if isinstance(part, dict) and part.get("type") == "text")
        message_id = message.get("id")
        if text.strip() and isinstance(message_id, str):
            return message_id, text
        return None
    return None


def slack_post_reply(client: Any) -> PostReply:
    def post(channel: str, thread_ts: str, text: str) -> None:
        client.chat_postMessage(
            channel=channel,
            thread_ts=thread_ts,
            text=text,
            unfurl_links=False,
            unfurl_media=False,
            link_names=False,
        )

    return post


class Bridge:
    def __init__(
        self,
        *,
        state: State,
        client: OpenCodeClient,
        config: BridgeConfig,
        self_user_id: str,
        self_bot_id: str,
        post_reply: PostReply,
        poller: HistoryPoller | None = None,
        collaboration_executor: RestrictedCollaborationExecutor | None = None,
        post_forward: Callable[[str, str], str] | None = None,
        queue_codex: Callable[[str, str], bool] | None = None,
        queue_agent: Callable[[str, str, str], bool] | None = None,
        post_agent: Callable[[str, str, str], str] | None = None,
    ):
        self._state = state
        self._client = client
        self._config = config
        self._self_user_id = self_user_id
        self._self_bot_id = self_bot_id
        self._post_reply = post_reply
        self._post_forward = post_forward
        self._queue_codex = queue_codex
        self._queue_agent = queue_agent
        self._post_agent = post_agent
        self._forward_lock = Lock()
        self._poller = poller
        self._collaboration_executor = collaboration_executor
        self._diagnostics_enabled = config.collab_enabled and collaboration_executor is not None
        if config.collab_enabled and collaboration_executor is None:
            logger.warning(_COLLAB_UNAVAILABLE)
        self._lock = Lock()
        self._stop = Event()
        self._worker: Thread | None = None
        self._work = False
        self._state.bind(config.workspace_id, config.channel_id, config.session_id)
        self._run_lock = Lock()

    def ping(self) -> None:
        self._client.ping()

    def handle(self, body: dict) -> None:
        self._ingest(lambda: classify(body, self._config, self._self_user_id, self._self_bot_id))

    def _ingest(self, classify_message: Callable[[], Incoming | None]) -> None:
        event = classify_message()
        if event is None:
            return
        if event.in_thread and self._reply_in_linked_thread(event):
            return
        with self._lock:
            if event.actor == "chatgpt":
                if self._diagnostics_enabled:
                    with self._state.collaboration(enabled=True) as collab:
                        self._collaborate(collab, event)
                    self._flush()
                    return
                if self._config.collab_enabled or _COLLAB_COMMAND.match(event.text):
                    return
            if event.in_thread and self._poller is not None:
                with self._state.collaboration(enabled=True, fixture_only=True) as collab:
                    fixture_thread = collab.fixture_thread(event.root_ts)
                    terminated = fixture_thread and collab.terminate(event)
                if fixture_thread:
                    if terminated:
                        self._flush()
                    return
            if event.actor == "owner" and self._owner(event):
                self._flush()
                return
            decision = self._state.claim(event)
            self._dispatch(decision, event.text, event.root_ts, announce=True, channel=event.channel)
            self._flush()

    def _collaborate(self, collab, event: Incoming) -> None:
        outcome = collab.receive(event)
        if outcome.kind == "reject":
            logger.warning("collaboration reply rejected: %s", outcome.reason)
        elif outcome.kind == "run":
            self._wake()
        elif outcome.kind == "terminate":
            logger.info("collaboration session %s closed following %s reply", outcome.session, event.source)

    def _owner(self, event: Incoming) -> bool:
        command = _COLLAB_COMMAND.match(event.text)
        if command is None:
            return False
        if command[1].lower() == "test":
            if event.text == TEST_COMMAND and self._poller is not None:
                with self._state.collaboration(enabled=True, fixture_only=True) as collab:
                    request = collab.start(event)
                if request is not None:
                    logger.info("collaboration transport test session %s started for %s", request.session, event.root_ts)
                    self._wake()
            return True
        if not self._diagnostics_enabled:
            self._post(event.root_ts, _COLLAB_UNAVAILABLE)
            return True
        with self._state.collaboration(enabled=True) as collab:
            if collab.terminate(event):
                logger.info("collaboration terminated by owner for %s", event.root_ts)
                return True
            request = collab.start(event)
            if request is not None:
                logger.info("collaboration session %s started for %s", request.session, event.root_ts)
                self._wake()
        return True

    def _post_relay_answer(self, root: str, reply: str | None) -> None:
        text = _escape_slack_markup(reply) if reply else "OpenCode did not return a reply."
        for part in split_slack_text(text):
            self._post(root, part)

    def _relay_sessions(self) -> None:
        if self._post_forward is None:
            return
        try:
            sessions = self._client.sessions()
        except Exception:
            logger.exception("listing OpenCode sessions failed")
            return
        for session in sessions:
            session_id = session.get("id")
            if not isinstance(session_id, str) or session_id == self._config.session_id or session.get("parentID"):
                continue
            self._relay_one(session)

    def _relay_one(self, session: dict) -> None:
        session_id = session["id"]
        try:
            context = self._client.context(session_id)
        except Exception:
            logger.exception("reading OpenCode session %s failed", session_id)
            return
        message = last_assistant_message(context)
        if message is None:
            return
        message_id, text = message
        if self._state.forwarded_thread(session_id, message_id) is not None:
            return
        root = self._state.session_thread(session_id)
        if root is None:
            label = " ".join((session.get("title") or "").split())[:120] or "Untitled session"
            root = self._post_forward(self._config.channel_id, f"OpenCode: {label} [{session_id[-8:]}]")
        for part in split_slack_text(_escape_slack_markup(text)):
            self._post(root, part)
        self._state.link_session(session_id, root, message_id)
        logger.info("relayed OpenCode session %s to thread %s", session_id, root)

    def _reply_in_linked_thread(self, event: Incoming) -> bool:
        if self._post_forward is None and self._post_agent is None:
            return False
        agent_session = next(
            (
                (provider, self._state.linked_agent_session(provider, event.root_ts))
                for provider in self._config.enabled_agent_providers
                if self._state.linked_agent_session(provider, event.root_ts) is not None
            ),
            None,
        )
        if agent_session is not None:
            provider, session_id = agent_session
            if (
                event.channel != self._config.channel_id
                or event.actor != "owner"
                or event.source != "event"
                or not self._state.claim_relay(f"codex:{event.key}")
            ):
                return True
            try:
                queued = (
                    self._queue_agent(provider, session_id, event.text)
                    if self._queue_agent is not None
                    else (
                        provider == "codex" and self._queue_codex is not None and self._queue_codex(session_id, event.text)
                    )
                )
            except Exception:
                logger.exception("Could not queue Slack reply to Codex session")
                queued = False
            if not queued:
                if self._post_agent is not None:
                    self._post_agent(provider, event.root_ts, f"{provider.title()} could not accept this reply.")
                else:
                    self._post(event.root_ts, f"{provider.title()} could not accept this reply.")
            else:
                logger.info("queued Slack reply for %s session %s", provider, session_id)
            return True
        session_id = self._state.linked_session(event.root_ts)
        if session_id is None:
            return False
        target = event.root_ts
        if event.actor != "owner" or event.source != "event" or not self._state.claim_relay(event.key):
            return True
        operation = sha256(event.key.encode()).hexdigest()
        metadata = {**self._metadata(target), "slack_reply_relay": True}
        try:
            with self._run_lock:
                reply = self._client.reply(session_id, event.text, operation, metadata)
        except Exception:
            logger.exception("Slack reply relay failed for session %s", session_id)
            self._post(target, "The bridge could not reach OpenCode for this reply.")
            return True
        self._post_relay_answer(target, reply or self._claim_transcript(session_id, operation))
        return True

    def _reply(self, session_id: str, event: Incoming, operation: str) -> str | None:
        metadata = {**self._metadata(event.root_ts), "slack_reply_relay": True}
        with self._run_lock:
            return self._client.reply(session_id, event.text, operation, metadata)

    def forward(self, session_id: str, message_id: str, text: str, title: str | None = None) -> str | None:
        if self._post_forward is None or session_id == self._config.session_id:
            return None
        with self._forward_lock:
            existing = self._state.forwarded_thread(session_id, message_id)
            if existing is not None:
                return existing
            root = self._state.session_thread(session_id)
            escaped = _escape_slack_markup(text)
            if root is not None:
                self._post_reply(self._config.channel_id, root, escaped)
            else:
                label = " ".join((title or "").split())[:120] or "Untitled session"
                head, *overflow = split_slack_text(f"OpenCode: {label} [{session_id[-8:]}]\n\n{escaped}")
                root = self._post_forward(self._config.channel_id, head)
                for part in overflow:
                    self._post_reply(self._config.channel_id, root, part)
            self._state.link_session(session_id, root, message_id)
            return root

    def forward_agent(self, provider: str, session_id: str, turn_id: str, text: str, title: str | None = None) -> str | None:
        if provider not in self._config.enabled_agent_providers or (self._post_forward is None and self._post_agent is None):
            return None
        if (
            not re.fullmatch(r"[A-Za-z0-9_.:-]{1,200}", session_id)
            or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,200}", turn_id)
            or not 1500 < len(text) <= 39000
        ):
            return None
        with self._forward_lock:
            claim = f"agent-forward:{provider}:{session_id}:{turn_id}"
            existing = self._state.agent_thread(provider, session_id)
            if self._state.claimed_relay(claim):
                return existing
            if existing is not None:
                for part in split_slack_text(_escape_slack_markup(text)):
                    if self._post_agent is not None:
                        self._post_agent(provider, existing, part)
                    else:
                        self._post_reply(self._config.channel_id, existing, part)
                self._state.claim_relay(claim)
                return existing
            label = " ".join((title or "").split())[:120] or f"{provider} session"
            head, *overflow = split_slack_text(
                f"{provider.title()}: {label} [{session_id[-8:]}]\n\n{_escape_slack_markup(text)}"
            )
            root = (
                self._post_agent(provider, "", head)
                if self._post_agent is not None
                else self._post_forward(self._config.channel_id, head)
            )
            for part in overflow:
                if self._post_agent is not None:
                    self._post_agent(provider, root, part)
                else:
                    self._post_reply(self._config.channel_id, root, part)
            self._state.link_agent_session(provider, session_id, root)
            self._state.claim_relay(claim)
            return root

    def forward_codex(self, session_id: str, turn_id: str, text: str, title: str | None = None) -> str | None:
        return self.forward_agent("codex", session_id, turn_id, text, title)

    def _claim_transcript(self, session_id: str, operation: str) -> str | None:
        try:
            messages = self._client.context(session_id)
        except Exception:
            logger.exception("Could not read the transcript for session %s", session_id)
            return None
        if not messages or messages[-1].get("type") != "idle" or messages[-1].get("outcome") != "succeeded":
            return None
        for message in reversed(messages[:-1]):
            if message.get("type") in {"idle", "user", "synthetic"}:
                return None
            content = message.get("content")
            if message.get("type") != "assistant" or not isinstance(content, list):
                continue
            text = "".join(part.get("text", "") for part in content if isinstance(part, dict) and part.get("type") == "text")
            if text.strip() and self._state.claim_relay(f"{operation}:{message.get('id')}"):
                return text
            return None
        return None

    def continue_thread(self, root_ts: str | None) -> Decision:
        with self._lock:
            decision = self._state.continue_thread(root_ts)
            self._dispatch(decision, _CONTINUE_TEXT, root_ts, announce=False)
            self._flush()
            return decision

    def start(self) -> None:
        if self._worker is not None:
            return
        self._worker = Thread(target=self._loop, name="slack-bridge-worker", daemon=True)
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        if self._worker is not None:
            self._worker.join(timeout=10.0)
            self._worker = None

    def _wake(self) -> None:
        self._work = True

    def _loop(self) -> None:
        interval = self._config.polling_interval_seconds
        while not self._stop.wait(interval if not self._work else 0.1):
            self._work = False
            try:
                self._cycle()
            except Exception:
                logger.exception("bridge cycle failed")

    def _cycle(self) -> None:
        self._relay_sessions()
        self._answer_pending()
        self._poll()
        with self._lock:
            self._flush()
            if self._diagnostics_enabled:
                self._resume_paused()

    def _answer_pending(self) -> None:
        executor = self._collaboration_executor
        if not self._config.collab_enabled or executor is None:
            return
        for session, _ in self._state.pending_sessions():
            pending = self._state.claim_pending(session)
            if pending is None:
                continue
            reply = None
            failure_reason = None
            completed = False
            with suppress(Exception):
                if self._state.execution_authorization(session) is None:
                    self._state.fail_pending(session, "authorization expired")
                    continue
                target = self._state.execution_session(session)
                if target is None:
                    target = executor.create_session(session)
                    if not self._state.bind_execution_session(session, target):
                        self._state.fail_pending(session, "session unavailable")
                        continue
                authorization = self._state.execution_authorization(session)
                if authorization is None:
                    self._state.fail_pending(session, "authorization expired")
                    continue
                scope, deadline = authorization
                try:
                    reply = executor.run(
                        target,
                        pending["prompt"],
                        f"collab{self._config.channel_id}{pending['correlation']}",
                        scope=scope,
                        deadline=deadline,
                    )
                except DiagnosticDenied:
                    failure_reason = "diagnostic command denied"
                except DiagnosticReadError:
                    failure_reason = "diagnostic API read failed"
                completed = True
            if failure_reason is not None:
                with self._lock, self._state.collaboration(enabled=True) as collab:
                    collab.close_failed_read(session, pending["correlation"], reason=failure_reason)
                    self._flush()
                logger.warning("%s for collaboration session %s", failure_reason, session)
                continue
            if not completed:
                self._state.fail_pending(session, "run failed")
                logger.warning("collaboration run failed for session %s", session)
                continue
            if not reply:
                self._state.fail_pending(session, "empty reply")
                logger.warning("collaboration run produced no reply for session %s", session)
                continue
            with self._lock:
                if self._state.execution_authorization(session) is not None:
                    self._state.answer_pending(session, reply)
                else:
                    self._state.fail_pending(session, "authorization expired")
                self._flush()

    def _poll(self) -> None:
        if self._poller is None:
            return
        with self._state.collaboration(enabled=True, fixture_only=not self._diagnostics_enabled) as collab:
            collab.expire()
            target = collab.monitor_target()
            if not target.roots:
                return
            checkpoint = collab.checkpoint()
            oldest = collab.acquisition_floor(checkpoint)
            messages, advanced = self._poller.poll(self._config.channel_id, roots=target.roots, checkpoint=oldest)
            for message in collab.filter(messages):
                self._polled(collab, message)
            collab.record_checkpoint(advanced)
            deliveries = collab.drain()
        for delivery in deliveries:
            self._state.stage_collaboration(
                [(delivery.key, delivery.text or "", delivery.payload)],
                fallback_thread=delivery.thread_ts,
                consume=(delivery.key,),
            )

    def _polled(self, collab, message: SlackMessage) -> None:
        event = classify_polled(_polled_shape(message), self._config, self._self_user_id, self._self_bot_id)
        if event is None or event.actor != "chatgpt":
            return
        self._collaborate(collab, event)

    def _resume_paused(self) -> None:
        while (root := self._state.next_due_root()) is not None:
            if not self._state.autoresume_due(root, delay=_AUTORESUME_SECONDS):
                break
            decision = self._state.continue_thread(root)
            self._dispatch(decision, _CONTINUE_TEXT, root, announce=False)
            self._flush()
            logger.info("auto-resumed thread %s", root)

    def _flush(self) -> None:
        if not self._diagnostics_enabled and self._poller is None:
            return
        fixture_only = not self._diagnostics_enabled
        with self._state.collaboration(enabled=True, fixture_only=fixture_only) as collab:
            deliveries = collab.drain()
        for delivery in deliveries:
            self._state.stage_collaboration(
                [(delivery.key, delivery.text or "", delivery.payload)],
                fallback_thread=delivery.thread_ts,
                consume=(delivery.key,),
            )
        for key, channel, thread_ts, text in self._state.outbox(fixture_only=fixture_only):
            framed = frame_delivery(key, text, self._config.chatgpt_user_id, self._config.collab_message_limit)
            self._post_reply(channel, thread_ts, framed)
            self._state.posted(key)
            logger.info("posted collaboration message %s to thread %s", key, thread_ts)

    def _dispatch(
        self, decision: Decision, text: str, fallback_root: str | None, *, announce: bool, channel: str | None = None
    ) -> None:
        if decision.kind == "ignore":
            return
        if decision.kind == "queue":
            self._queue(decision, text, channel)
            return
        if decision.kind == "run":
            self._run(decision, text, fallback_root, channel)
            return
        if not announce:
            return
        thread_ts = decision.root_ts or fallback_root
        if thread_ts is None:
            return
        if decision.kind == "none":
            self._post(thread_ts, _NO_PAUSED, channel)
        elif decision.kind == "choose":
            self._post(thread_ts, _CHOOSE_PROMPT.format(choices="\n".join(decision.choices)), channel)

    def _queue(self, decision: Decision, text: str, channel: str | None = None) -> None:
        if decision.operation_id is None:
            return
        try:
            self._client.queue(text, decision.operation_id, self._metadata(decision.root_ts))
        except Exception:
            logger.exception("queuing Slack text failed for thread %s", decision.root_ts)
            if decision.root_ts is not None:
                self._post(decision.root_ts, "The bridge could not queue this message to OpenCode.", channel)
            return
        logger.info("queued Slack text for thread %s", decision.root_ts)

    def _run(self, decision: Decision, text: str, fallback_root: str | None, channel: str | None = None) -> None:
        if decision.operation_id is None:
            return
        thread_ts = decision.root_ts or fallback_root
        try:
            reply = self._execute(text, decision.operation_id, self._metadata(decision.root_ts))
        except Exception:
            logger.exception("OpenCode run failed for thread %s", thread_ts)
            if thread_ts is not None:
                self._post(thread_ts, "The bridge lost contact with OpenCode while running this request.", channel)
            return
        if reply is None:
            logger.warning("OpenCode run produced no reply for thread %s", thread_ts)
            return
        if thread_ts is None:
            return
        self._post(thread_ts, self._render(reply, decision.allow_chatgpt_mention), channel)

    def _execute(self, text: str, operation_id: str, metadata: dict) -> str | None:
        with self._run_lock:
            return self._client.run(text, operation_id, metadata)

    def _post(self, thread_ts: str, text: str, channel: str | None = None) -> None:
        self._post_reply(channel or self._config.channel_id, thread_ts, text)
        logger.info("posted Slack reply for thread %s", thread_ts)

    def _render(self, reply: str, allow_chatgpt_mention: bool) -> str:
        text = _escape_slack_markup(reply)
        if allow_chatgpt_mention and not self._config.collab_enabled:
            text = f"{text}\n\n<@{self._config.chatgpt_user_id}>"
        return text

    def _metadata(self, root_ts: str | None) -> dict:
        return {"channel": self._config.channel_id, "thread_ts": root_ts}


def _polled_shape(message: SlackMessage) -> dict:
    return {
        "type": message.type,
        "channel": message.channel,
        "channel_type": "im" if message.channel.startswith("D") else "channel",
        "ts": message.ts,
        "thread_ts": message.thread_ts,
        "text": message.text,
        "app_id": message.app_id,
        "user": message.user,
        "bot_id": message.bot_id,
        "subtype": message.subtype,
    }


def _slack_web_client(token: str | None) -> Any:
    from slack_sdk import WebClient

    return WebClient(token=token, retry_handlers=[])


def create_app(
    bridge_factory: Callable[[Any], Bridge],
    *,
    app_factory: Callable[..., Any] | None = None,
    client_factory: Callable[[str | None], Any] | None = None,
) -> Any:
    if app_factory is None:
        from slack_bolt import App

        app_factory = App
    client = (client_factory or _slack_web_client)(os.environ.get("SLACK_BOT_TOKEN"))
    app = app_factory(token=os.environ.get("SLACK_BOT_TOKEN"), client=client)
    bridge = bridge_factory(app)

    def listener(body, logger):
        bridge.handle(body)

    app.message()(listener)
    app.event("app_mention")(listener)
    app.event("message")(listener)
    return app
