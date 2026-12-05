# systemd user unit

`slack-bridge.service` runs the bridge from this checkout as a systemd user service.

Install or update:

```sh
cp deploy/slack-bridge.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now slack-bridge.service
```

The unit assumes the checkout is at `~/Projects/PycharmProjects/slack-agent/slack-listener`, the virtualenv at `.venv`, the bridge configuration at `.bridge/bridge.toml`, and Slack credentials in `~/.config/slack-bridge/env`. Adjust the three paths in the unit if the checkout moves.

Check it:

```sh
systemctl --user status slack-bridge.service
journalctl --user -u slack-bridge.service -f
```
