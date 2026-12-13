"""``LISTEN outbox_ready`` on a dedicated connection, merged with the poll timer (spec §5.3
step 0, §2.2, §6.4).

The API and the Handler send ``NOTIFY outbox_ready`` after COMMIT of a transaction that created
a due row. :class:`OutboxListener` keeps one asyncpg connection outside the worker pool, turns
every notification into :meth:`Wakeup.notify` and nothing else: the payload is never read, so
a forged or garbage NOTIFY can at most cause one extra empty claim. :meth:`Wakeup.wait` returns
on a notification or after ``OUTBOX_POLL_MS``, whichever comes first, so delayed rows, lost
notifications and a broken LISTEN connection are still covered by polling, and an idle
Publisher sleeps instead of spinning.

A lost connection (termination callback or a failed liveness probe) is reopened with a delay
of 1, 2, 4… up to 30 s. The count starts over only after a connection answered a liveness
probe: a server that accepts and drops at once, or refuses ``LISTEN``, is not retried every
second. After every (re)connect the Publisher is woken once, because notifications sent while
nobody listened are gone.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Any, Final, Protocol

import asyncpg
from pydantic import SecretStr

from payments.observability import Logger, get_logger
from payments.settings import WorkerSettings

CHANNEL: Final = "outbox_ready"
APPLICATION_NAME: Final = "payments-listen"
CONNECT_TIMEOUT_SECONDS: Final = 5.0
PROBE_INTERVAL_SECONDS: Final = 10.0
PROBE_TIMEOUT_SECONDS: Final = 5.0
CLOSE_TIMEOUT_SECONDS: Final = 2.0
RECONNECT_CAP_SECONDS: Final = 30.0
_CAP_EXPONENT: Final = 5  # 2^5 = 32 > 30: larger exponents only grow the integer

log = get_logger("payments.db.listen")


class ListenConnection(Protocol):
    """The part of :class:`asyncpg.Connection` the listener uses."""

    async def add_listener(self, channel: str, callback: Callable[..., object]) -> None: ...

    def add_termination_listener(self, callback: Callable[..., object]) -> None: ...

    async def fetchval(self, query: str, *args: Any) -> Any: ...

    async def close(self) -> None: ...

    def terminate(self) -> None: ...

    def is_closed(self) -> bool: ...


type Connect = Callable[[], Awaitable[ListenConnection]]
type Sleep = Callable[[float], Awaitable[None]]

_CONNECTION_ERRORS: Final = (OSError, asyncpg.PostgresError, asyncpg.InterfaceError)


class WakeReason(StrEnum):
    NOTIFY = "notify"
    POLL = "poll"


def reconnect_delay(failures: int) -> float:
    """``min(30, 2^(failures−1))`` seconds: 1, 2, 4, 8, 16, 30, 30…"""
    if failures < 1:
        raise ValueError("failures starts at 1")
    return min(RECONNECT_CAP_SECONDS, float(2 ** min(failures - 1, _CAP_EXPONENT)))


async def _wait(event: asyncio.Event, seconds: float) -> bool:
    """``True`` if ``event`` is set within ``seconds``."""
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        return False
    return True


class Wakeup:
    """The Publisher's sleep: a notification ends it early, the poll interval bounds it."""

    def __init__(self, poll_seconds: float) -> None:
        if poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")
        self.poll_seconds = poll_seconds
        self._event = asyncio.Event()

    @classmethod
    def from_settings(cls, settings: WorkerSettings) -> Wakeup:
        return cls(settings.outbox_poll_ms / 1000)

    def notify(self) -> None:
        self._event.set()

    @property
    def pending(self) -> bool:
        return self._event.is_set()

    async def wait(self) -> WakeReason:
        """Return at once if woken since the last call, else after a NOTIFY or the poll.

        The flag is cleared on return, before the caller claims: a notification that arrives
        while the caller drains the outbox wakes the next ``wait`` immediately, never lost.
        """
        woken = await _wait(self._event, self.poll_seconds)
        self._event.clear()
        return WakeReason.NOTIFY if woken else WakeReason.POLL


def listen_connector(
    settings: WorkerSettings,
    password: SecretStr,
    *,
    connect_timeout: float = CONNECT_TIMEOUT_SECONDS,
) -> Connect:
    """A factory of the dedicated connection: worker role, not from the pool (§2.2)."""

    async def connect() -> ListenConnection:
        connection: ListenConnection = await asyncpg.connect(
            host=settings.db_host,
            port=settings.db_port,
            user=settings.db_user,
            password=password.get_secret_value(),
            database=settings.db_name,
            timeout=connect_timeout,
            statement_cache_size=0,
            server_settings={"application_name": APPLICATION_NAME},
        )
        return connection

    return connect


class OutboxListener:
    """Runs until cancelled; :attr:`connected` feeds the worker's health summary (§7.3)."""

    def __init__(
        self,
        connect: Connect,
        wakeup: Wakeup,
        *,
        probe_interval: float = PROBE_INTERVAL_SECONDS,
        probe_timeout: float = PROBE_TIMEOUT_SECONDS,
        sleep: Sleep = asyncio.sleep,
        logger: Logger = log,
    ) -> None:
        self._connect = connect
        self._wakeup = wakeup
        self._probe_interval = probe_interval
        self._probe_timeout = probe_timeout
        self._sleep = sleep
        self._log = logger
        self._connected = False

    @property
    def connected(self) -> bool:
        return self._connected

    def _on_notify(self, *_ignored: object) -> None:
        # (connection, pid, channel, payload): the payload is untrusted and never parsed.
        self._wakeup.notify()

    async def run(self) -> None:
        failures = 0
        while True:
            try:
                connection = await self._connect()
            except _CONNECTION_ERRORS as exc:
                failures += 1
                self._log.warning(
                    "outbox.listen_connect_failed",
                    component="listen",
                    error_code=type(exc).__name__,
                    count=failures,
                )
            else:
                try:
                    proven = await self._listen(connection)
                finally:
                    self._connected = False
                    await self._dispose(connection)
                failures = 1 if proven else failures + 1
            delay = reconnect_delay(failures)
            self._log.info(
                "outbox.listen_reconnect", component="listen", delay_seconds=delay, count=failures
            )
            await self._sleep(delay)

    async def _listen(self, connection: ListenConnection) -> bool:
        """Serve one connection until it is lost; returns normally on loss.

        Returns whether the connection answered at least one liveness probe.
        """
        lost = asyncio.Event()
        connection.add_termination_listener(lambda *_: lost.set())
        try:
            await connection.add_listener(CHANNEL, self._on_notify)
        except _CONNECTION_ERRORS as exc:
            self._lost(exc)
            return False
        self._connected = True
        self._log.info("outbox.listen_connected", component="listen", state="connected")
        # Anything committed while nobody listened is picked up now, not at the next poll.
        self._wakeup.notify()
        proven = False
        while True:
            if await _wait(lost, self._probe_interval):
                self._lost(None)
                return proven
            try:
                async with asyncio.timeout(self._probe_timeout):
                    await connection.fetchval("SELECT 1")
            except (*_CONNECTION_ERRORS, TimeoutError) as exc:
                self._lost(exc)
                return proven
            proven = True

    def _lost(self, exc: BaseException | None) -> None:
        self._connected = False
        self._log.warning(
            "outbox.listen_lost",
            component="listen",
            state="disconnected",
            error_code=type(exc).__name__ if exc is not None else "terminated",
        )

    async def _dispose(self, connection: ListenConnection) -> None:
        if connection.is_closed():
            return
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT_SECONDS):
                await connection.close()
        except (*_CONNECTION_ERRORS, TimeoutError):
            connection.terminate()
        except BaseException:
            # Cancelled again while closing: do not leave the socket behind.
            connection.terminate()
            raise
