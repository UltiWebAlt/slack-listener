import logging
import time
from collections.abc import Callable
from pathlib import Path
from time import monotonic

from bridge.discovery import Service
from bridge.opencode import _RUN_TIMEOUT, OpenCodeClient, OpenCodeError, OpenCodeUnavailable

logger = logging.getLogger(__name__)


class ResilientClient:
    def __init__(
        self,
        service_file: Path,
        session_id: str,
        *,
        discover: Callable[[Path], Service],
        retry_delays: tuple[float, ...] = (2, 4, 8, 16, 30),
        sleep: Callable[[float], None] = time.sleep,
        session_deadline: float = 30.0,
        run_timeout: float = _RUN_TIMEOUT,
    ):
        self._service_file = service_file
        self._session_id = session_id
        self._discover = discover
        self._retry_delays = retry_delays
        self._sleep = sleep
        self._session_deadline = session_deadline
        self._run_timeout = run_timeout
        self._client: OpenCodeClient | None = None

    def _client_now(self) -> OpenCodeClient:
        if self._client is None:
            self._refresh()
        return self._client

    @property
    def endpoint(self) -> tuple[str, str | None]:
        return self._client_now().endpoint

    def _refresh(self) -> None:
        service = self._discover(self._service_file)
        if self._client is None:
            self._client = OpenCodeClient(service.url, self._session_id, service.password, run_timeout=self._run_timeout)
            logger.info("discovered OpenCode service at %s", service.url)
        elif self._client.rediscover(service.url, service.password):
            logger.info("OpenCode service relocated to %s", service.url)

    def _rediscover(self) -> None:
        try:
            self._refresh()
        except OpenCodeError as error:
            logger.warning("OpenCode service discovery failed (%s)", error)

    def _attempt(self, call: Callable[[OpenCodeClient], object]) -> object:
        for index, delay in enumerate(self._retry_delays):
            try:
                return call(self._client_now())
            except OpenCodeUnavailable as error:
                if index == len(self._retry_delays) - 1:
                    raise
                logger.warning("OpenCode request failed (%s); retrying in %.1fs", error, delay)
                self._sleep(delay)
                self._rediscover()
        raise AssertionError("unreachable")

    def ping(self) -> None:
        deadline = self._session_deadline
        self._attempt(lambda client: client.check_session(monotonic() + deadline))

    def queue(self, text: str, operation_id: str, metadata: dict) -> None:
        self._attempt(lambda client: client.queue(text, operation_id, metadata))

    def create_diagnostic_session(self, collaboration_id: int, directory: Path) -> str:
        self._refresh()
        return self._client_now().create_diagnostic_session(collaboration_id, directory)

    def run(self, text: str, operation_id: str, metadata: dict) -> str | None:
        return self._attempt(lambda client: client.run(text, operation_id, metadata))

    def reply(self, session_id: str, text: str, operation_id: str, metadata: dict) -> str | None:
        return self._attempt(lambda client: client.reply(session_id, text, operation_id, metadata))

    def context(self, session_id: str) -> list[dict]:
        return self._attempt(lambda client: client.context(session_id))

    def sessions(self) -> list[dict]:
        return self._attempt(lambda client: client.sessions())
