import time
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class SlackMessage:
    channel: str
    ts: str
    thread_ts: str | None
    text: str
    app_id: str | None
    user: str | None
    bot_id: str | None
    subtype: str | None
    type: str = "message"


@dataclass(frozen=True)
class HistoryPage:
    messages: tuple[SlackMessage, ...]
    has_more: bool = False
    next_cursor: str | None = None


class SlackHistory(Protocol):
    def history(self, channel: str, *, oldest: str | None, cursor: str | None) -> HistoryPage: ...

    def replies(self, channel: str, ts: str, *, oldest: str | None, cursor: str | None) -> HistoryPage: ...


class SlackApiError(RuntimeError):
    def __init__(self, message: str, *, retry_after: float | None = None, transient: bool = False):
        super().__init__(message)
        self.retry_after = retry_after
        self.transient = transient


class WebApiHistory:
    def __init__(self, client, *, page_limit: int = 200):
        self._client = client
        self._page_limit = page_limit

    def _call(self, method: str, **params):
        from slack_sdk.errors import SlackApiError as SdkError

        try:
            return self._client.api_call(method, http_verb="GET", params=params)
        except SdkError as error:
            response = error.response
            if response is not None and response.status_code == 429:
                raise SlackApiError(method, retry_after=float(response.headers.get("Retry-After", 60)), transient=True)
            if response is not None and response.status_code >= 500:
                raise SlackApiError(method, transient=True)
            raise SlackApiError(method, transient=False)
        except OSError as error:
            raise SlackApiError(method, transient=True) from error

    def _page(self, method: str, **params) -> HistoryPage:
        response = self._call(method, **params)
        messages = tuple(
            SlackMessage(
                channel=params["channel"],
                ts=item.get("ts"),
                thread_ts=item.get("thread_ts"),
                text=item.get("text"),
                app_id=item.get("app_id"),
                user=item.get("user"),
                bot_id=item.get("bot_id"),
                subtype=item.get("subtype"),
                type=item.get("type"),
            )
            for item in response.get("messages", [])
        )
        metadata = response.get("response_metadata") or {}
        cursor = metadata.get("next_cursor") or None
        return HistoryPage(messages, bool(cursor), cursor)

    def history(self, channel: str, *, oldest: str | None, cursor: str | None) -> HistoryPage:
        params = {"channel": channel, "limit": self._page_limit, "inclusive": True}
        if oldest is not None:
            params["oldest"] = oldest
        if cursor is not None:
            params["cursor"] = cursor
        return self._page("conversations.history", **params)

    def replies(self, channel: str, ts: str, *, oldest: str | None, cursor: str | None) -> HistoryPage:
        params = {"channel": channel, "ts": ts, "limit": self._page_limit}
        if oldest is not None:
            params["oldest"] = oldest
        if cursor is not None:
            params["cursor"] = cursor
        return self._page("conversations.replies", **params)


def _ts(value: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


CHECKPOINT_FLOOR = "0.000001"


def parse_slack_ts(value: str) -> int:
    if not isinstance(value, str) or "." not in value:
        raise ValueError(f"not a Slack timestamp: {value!r}")
    seconds, _, fraction = value.partition(".")
    if not seconds.isdigit() or not fraction.isdigit():
        raise ValueError(f"not a Slack timestamp: {value!r}")
    return int(seconds) * 1_000_000 + int(fraction[:6].ljust(6, "0"))


def format_slack_ts(micros: int) -> str:
    return f"{micros // 1_000_000}.{micros % 1_000_000:06d}"


class HistoryPoller:
    def __init__(
        self,
        history: SlackHistory,
        *,
        max_pages: int = 10,
        backoff_base: float = 1.0,
        backoff_cap: float = 60.0,
        sleep=time.sleep,
        clock=time.time,
    ):
        self._history = history
        self._max_pages = max_pages
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._sleep = sleep
        self._clock = clock

    def _with_retry(self, call):
        delay = self._backoff_base
        while True:
            try:
                return call()
            except SlackApiError as error:
                if not error.transient:
                    raise
                wait = max(error.retry_after or 0.0, delay)
                self._sleep(wait)
                delay = min(delay * 2, self._backoff_cap)

    def poll(self, channel: str, *, roots: tuple[str, ...], checkpoint: str | None) -> tuple[tuple[SlackMessage, ...], str]:
        oldest = checkpoint if checkpoint else CHECKPOINT_FLOOR
        found: list[SlackMessage] = []
        for root in roots:
            found.extend(self._thread(channel, root, oldest))
        for message in self._channel(channel, oldest):
            found.append(message)
            if message.thread_ts is None:
                found.extend(self._thread(channel, message.ts, oldest))
        seen: dict[str, SlackMessage] = {}
        current = parse_slack_ts(oldest)
        for message in found:
            if parse_slack_ts(message.ts) > current:
                seen[message.ts] = message
        advanced = max((parse_slack_ts(message.ts) for message in seen.values()), default=current)
        return tuple(seen[key] for key in sorted(seen, key=parse_slack_ts)), format_slack_ts(max(current, advanced))

    def _channel(self, channel: str, oldest: str) -> list[SlackMessage]:
        messages: list[SlackMessage] = []
        cursor = None
        for _ in range(self._max_pages):
            page = self._with_retry(lambda cursor=cursor: self._history.history(channel, oldest=oldest, cursor=cursor))
            messages.extend(page.messages)
            if not page.has_more or page.next_cursor is None:
                break
            cursor = page.next_cursor
        return messages

    def _thread(self, channel: str, root: str, oldest: str) -> list[SlackMessage]:
        messages: list[SlackMessage] = []
        cursor = None
        for _ in range(self._max_pages):
            page = self._with_retry(
                lambda cursor=cursor: self._history.replies(channel=channel, ts=root, oldest=oldest, cursor=cursor)
            )
            messages.extend(page.messages)
            if not page.has_more or page.next_cursor is None:
                break
            cursor = page.next_cursor
        return messages


class HistoryMonitor:
    def __init__(self, poller: HistoryPoller, state, channel: str):
        self._poller = poller
        self._state = state
        self._channel = channel

    def run_once(self) -> list[str]:
        with self._state.monitor_snapshot() as monitor:
            if not monitor.active:
                return []
            paused = monitor.paused
            messages, advanced = self._poller.poll(self._channel, roots=monitor.roots, checkpoint=monitor.checkpoint)
            self._state.monitor_record(advanced, messages if paused else self._state.monitor_filter(messages))
        return [] if paused else [message.ts for message in messages if self._state.monitor_claimed(message.ts)]
