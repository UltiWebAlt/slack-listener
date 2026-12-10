import faulthandler
import logging
import os
import signal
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


def build_bridge(
    app, config: BridgeConfig, *, collaboration_executor: RestrictedCollaborationExecutor | None = None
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
    )


def build_app(
    config: BridgeConfig,
    *,
    app_factory: Callable[..., Any] | None = None,
    client_factory: Callable[[str | None], Any] | None = None,
    bridge_builder: Callable[[Any, BridgeConfig], Bridge] | None = None,
) -> tuple[Any, Bridge]:
    created: dict[str, Bridge] = {}
    build = bridge_builder or build_bridge

    def factory(app: Any) -> Bridge:
        bridge = build(app, config)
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
    app, bridge = build_app(config)
    bridge.ping()
    logging.getLogger(__name__).info("verified OpenCode session %s", config.session_id)
    bridge.start()
    try:
        with serve_control(config.control_socket, bridge):
            _socket_mode_handler()(app, os.environ["SLACK_APP_TOKEN"]).start()
    finally:
        bridge.stop()


if __name__ == "__main__":
    main()
