import logging
import os
from collections.abc import Callable
from threading import Lock
from typing import Any

from bridge.config import BridgeConfig
from bridge.events import classify
from bridge.opencode import OpenCodeClient
from bridge.state import Decision, State

logger = logging.getLogger(__name__)

PostReply = Callable[[str, str, str], None]

_CONTINUE_TEXT = "continue"
_NO_PAUSED = "No paused threads to continue."
_CHOOSE_PROMPT = "Multiple threads are paused. Continue one by thread ID:\n{choices}"


def _escape_slack_markup(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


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
    ):
        self._state = state
        self._client = client
        self._config = config
        self._self_user_id = self_user_id
        self._self_bot_id = self_bot_id
        self._post_reply = post_reply
        self._lock = Lock()
        self._state.bind(config.workspace_id, config.channel_id, config.session_id)

    def ping(self) -> None:
        self._client.ping()

    def handle(self, body: dict) -> None:
        event = classify(body, self._config, self._self_user_id, self._self_bot_id)
        if event is None:
            return
        with self._lock:
            decision = self._state.claim(event)
            self._dispatch(decision, event.text, event.root_ts, announce=True)

    def continue_thread(self, root_ts: str | None) -> Decision:
        with self._lock:
            decision = self._state.continue_thread(root_ts)
            self._dispatch(decision, _CONTINUE_TEXT, root_ts, announce=False)
            return decision

    def _dispatch(self, decision: Decision, text: str, fallback_root: str | None, *, announce: bool) -> None:
        if decision.kind == "ignore":
            return
        if decision.kind == "queue":
            self._queue(decision, text)
            return
        if decision.kind == "run":
            self._run(decision, text, fallback_root)
            return
        if not announce:
            return
        thread_ts = decision.root_ts or fallback_root
        if thread_ts is None:
            return
        if decision.kind == "none":
            self._post(thread_ts, _NO_PAUSED)
        elif decision.kind == "choose":
            self._post(thread_ts, _CHOOSE_PROMPT.format(choices="\n".join(decision.choices)))

    def _queue(self, decision: Decision, text: str) -> None:
        if decision.operation_id is None:
            return
        self._client.queue(text, decision.operation_id, self._metadata(decision.root_ts))
        logger.info("queued Slack text for thread %s", decision.root_ts)

    def _run(self, decision: Decision, text: str, fallback_root: str | None) -> None:
        if decision.operation_id is None:
            return
        thread_ts = decision.root_ts or fallback_root
        reply = self._client.run(text, decision.operation_id, self._metadata(decision.root_ts))
        if reply is None:
            logger.warning("OpenCode run produced no reply for thread %s", thread_ts)
            return
        if thread_ts is None:
            return
        self._post(thread_ts, self._render(reply, decision.allow_chatgpt_mention))

    def _post(self, thread_ts: str, text: str) -> None:
        self._post_reply(self._config.channel_id, thread_ts, text)
        logger.info("posted Slack reply for thread %s", thread_ts)

    def _render(self, reply: str, allow_chatgpt_mention: bool) -> str:
        text = _escape_slack_markup(reply)
        if allow_chatgpt_mention:
            text = f"{text}\n\n<@{self._config.chatgpt_user_id}>"
        return text

    def _metadata(self, root_ts: str | None) -> dict:
        return {"channel": self._config.channel_id, "thread_ts": root_ts}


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
    return app
