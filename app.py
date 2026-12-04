import logging
import os
from pathlib import Path

from slack_bolt.adapter.socket_mode import SocketModeHandler

from bridge.config import BridgeConfig, load_config
from bridge.opencode import OpenCodeClient
from bridge.service import Bridge, create_app, slack_post_reply
from bridge.state import State


def build_bridge(app, config: BridgeConfig) -> Bridge:
    identity = app.client.auth_test()
    return Bridge(
        state=State(config.state_path, config.max_bot_turns),
        client=OpenCodeClient(config.opencode_url, config.session_id, os.environ.get("OPENCODE_PASSWORD")),
        config=config,
        self_user_id=identity["user_id"],
        self_bot_id=identity["bot_id"],
        post_reply=slack_post_reply(app.client),
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    config = load_config(Path(os.environ.get("BRIDGE_CONFIG", "bridge.toml")))
    app = create_app(lambda app: build_bridge(app, config))
    SocketModeHandler(app, os.environ["SLACK_APP_TOKEN"]).start()


if __name__ == "__main__":
    main()
