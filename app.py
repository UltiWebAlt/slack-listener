import faulthandler
import logging
import os
import shutil
import signal
import subprocess
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from bridge.config import BridgeConfig, load_config
from bridge.control import serve_control
from bridge.diagnostic_executor import DiagnosticExecutor
from bridge.diagnostic_reads import DiagnosticReads
from bridge.discovery import discover
from bridge.history import HistoryPoller, WebApiHistory
from bridge.resilient import ResilientClient
from bridge.service import Bridge, RestrictedCollaborationExecutor, create_app, slack_post_reply
from bridge.state import State


def thread_forward(client: Any) -> Callable[[str, str], str]:
    def post(channel: str, text: str) -> str:
        result = client.chat_postMessage(
            channel=channel,
            text=text,
            mrkdwn=False,
            unfurl_links=False,
            unfurl_media=False,
        )
        if not result.get("ok") or result.get("channel") != channel or not isinstance(result.get("ts"), str):
            raise ValueError("Slack did not confirm the forwarded post")
        return result["ts"]

    return post


def queue_codex(session_id: str, text: str) -> bool:
    configured = os.environ.get("CODEX_RELAY_COMMAND")
    command = configured or shutil.which("codex")
    if not command or (configured and (not Path(configured).is_absolute() or not os.access(configured, os.X_OK))):
        logging.getLogger(__name__).error("Codex relay CLI is unavailable or not executable")
        return False
    result = subprocess.run(
        [command, "queue", "--thread", session_id, "--message", text, "--resume"],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if result.returncode != 0:
        return False
    return "failed to resume" not in (result.stderr + result.stdout).lower()


def build_bridge(
    app,
    config: BridgeConfig,
    *,
    collaboration_executor: RestrictedCollaborationExecutor | None = None,
    agent_clients: dict[str, Any] | None = None,
) -> Bridge:
    identity = app.client.auth_test()
    if identity["team_id"] != config.workspace_id:
        raise ValueError("Slack authentication returned a different workspace")
    client = ResilientClient(config.service_file, config.session_id, discover=discover)
    if collaboration_executor is None and os.environ.get("BRIDGE_RESTRICTED_DIAGNOSTICS") == "1":
        lens_token = os.environ.get("BRIDGE_LENS_READ_TOKEN")
        litellm_token = os.environ.get("BRIDGE_LITELLM_READ_TOKEN")
        if not lens_token or not litellm_token:
            raise ValueError("Restricted diagnostics require both diagnostic credentials")
        reads = DiagnosticReads(lens_token, litellm_token, os.environ.get("BRIDGE_LITELLM_USAGE_TOKEN"))
        directory = Path(__file__).resolve().parent
        collaboration_executor = DiagnosticExecutor(
            lambda session: client.create_diagnostic_session(session, directory), reads
        )

    agent_clients = agent_clients or {}
    provider_bot_ids = set()
    for provider, agent_app in agent_clients.items():
        agent_identity = agent_app.client.auth_test()
        if agent_identity["team_id"] != config.workspace_id:
            raise ValueError(f"{provider} Slack authentication returned a different workspace")
        if agent_identity["bot_id"] == identity["bot_id"] or agent_identity["bot_id"] in provider_bot_ids:
            raise ValueError("agent providers must use distinct Slack bot identities")
        provider_bot_ids.add(agent_identity["bot_id"])

    def post_agent(provider: str, thread_ts: str, text: str) -> str:
        agent_app = agent_clients.get(provider)
        if agent_app is None:
            raise ValueError("provider has no Slack sender configured")
        result = agent_app.client.chat_postMessage(
            channel=config.channel_id,
            text=text,
            mrkdwn=False,
            unfurl_links=False,
            unfurl_media=False,
            **({"thread_ts": thread_ts} if thread_ts else {}),
        )
        if not result.get("ok") or result.get("channel") != config.channel_id or not isinstance(result.get("ts"), str):
            raise ValueError("provider Slack app did not confirm the post")
        return result["ts"]

    return Bridge(
        state=State(config.state_path, config.max_bot_turns, channel_id=config.channel_id),
        client=client,
        config=config,
        self_user_id=identity["user_id"],
        self_bot_id=identity["bot_id"],
        post_reply=slack_post_reply(app.client),
        poller=HistoryPoller(WebApiHistory(app.client)),
        collaboration_executor=collaboration_executor,
        post_forward=thread_forward(app.client) if config.thread_relay else None,
        post_agent=post_agent if agent_clients else None,
        queue_agent=lambda provider, session_id, text: queue_codex(session_id, text) if provider == "codex" else False,
    )


def build_app(
    config: BridgeConfig,
    *,
    app_factory: Callable[..., Any] | None = None,
    client_factory: Callable[[str | None], Any] | None = None,
    bridge_builder: Callable[[Any, BridgeConfig], Bridge] | None = None,
    agent_clients: dict[str, Any] | None = None,
) -> tuple[Any, Bridge]:
    created: dict[str, Bridge] = {}
    build = bridge_builder or build_bridge

    def factory(app: Any) -> Bridge:
        bridge = build(app, config, agent_clients=agent_clients) if agent_clients else build(app, config)
        created["bridge"] = bridge
        return bridge

    app = create_app(factory, app_factory=app_factory, client_factory=client_factory)
    return app, created["bridge"]


def _socket_mode_handler():
    from slack_bolt.adapter.socket_mode import SocketModeHandler

    return SocketModeHandler


def _syslog_handler(logger: logging.Logger, *, path: str = "/dev/log") -> logging.Handler | None:
    from logging.handlers import SysLogHandler

    if not os.path.exists(path):
        return None
    try:
        handler = SysLogHandler(address=path, facility=SysLogHandler.LOG_DAEMON)
    except OSError:
        return None
    handler.setLevel(logging.ERROR)
    handler.setFormatter(logging.Formatter("slack-bridge[%(process)d]: %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(handler)
    return handler


def _log_uncaught(exc_type: type[BaseException], exc: BaseException, traceback: Any) -> None:
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, traceback)
        return
    logging.getLogger("slack_bridge").error("uncaught exception", exc_info=(exc_type, exc, traceback))


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    _syslog_handler(logging.getLogger())
    sys.excepthook = _log_uncaught
    threading.excepthook = lambda args: _log_uncaught(args.exc_type, args.exc_value, args.exc_traceback)
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    config = load_config(Path(os.environ.get("BRIDGE_CONFIG", "bridge.toml")))
    agent_clients = {}
    agent_handlers = []
    if "codex" in getattr(config, "enabled_agent_providers", ()):
        bot_token = os.environ.get("CODEX_SLACK_BOT_TOKEN")
        app_token = os.environ.get("CODEX_SLACK_APP_TOKEN")
        if not bot_token or not app_token:
            raise ValueError("Codex relay requires CODEX_SLACK_BOT_TOKEN and CODEX_SLACK_APP_TOKEN")
        from slack_bolt import App

        codex_app = App(token=bot_token)
        agent_clients["codex"] = codex_app
        agent_handlers.append((codex_app, app_token))
    app, bridge = build_app(config, agent_clients=agent_clients)
    for codex_app, _ in agent_handlers:
        listener = lambda body, logger: bridge.handle(body)
        codex_app.event("app_mention")(listener)
        codex_app.event("message")(listener)
    bridge.ping()
    logging.getLogger(__name__).info("verified OpenCode session %s", config.session_id)
    bridge.start()
    try:
        with serve_control(config.control_socket, bridge):
            handlers = [_socket_mode_handler()(app, os.environ["SLACK_APP_TOKEN"])]
            handlers.extend(_socket_mode_handler()(agent_app, token) for agent_app, token in agent_handlers)
            threads = [threading.Thread(target=handler.start, daemon=True) for handler in handlers]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
    finally:
        bridge.stop()


if __name__ == "__main__":
    main()
