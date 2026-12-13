"""Quarantine of untrusted and poison messages (spec §6.1; plan task 5.5).

* :class:`Quarantine` publishes an ``invalid.message`` to ``payments.dlq`` on its own channel
  with publisher confirms and ``on_return_raises`` (§5.1: one channel for the subscription, one
  for the outbox publisher, one for the quarantine). Only a confirm without ``basic.return``
  is success; everything else raises :class:`~payments.adapters.rabbit.PublishFailed` and the
  caller must leave the original message unacknowledged.
* :class:`FailureCounter` keeps the consecutive handler failures per message for the poison
  rule: on the :data:`~payments.domain.constants.QUARANTINE_THRESHOLD`-th failure in a row the
  message is quarantined as ``handler_error``. The counter lives in memory only and is bounded
  in size and age; a restart resets it (§6.1, "Ядовитое сообщение").
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Final, Protocol

import aio_pika
from aio_pika.abc import AbstractConnection

from payments.adapters.rabbit import (
    QUARANTINE_ROUTE,
    ConfirmedPublisher,
    PublishErrorCode,
    PublishFailed,
    Route,
    quarantine_message,
)
from payments.domain.messages import InvalidMessageEnvelope

COUNTER_MAX_ENTRIES: Final = 1024
COUNTER_TTL_SECONDS: Final = 3600.0
# Extra time over the channel's own confirm timeout before the whole publish is given up.
DEADLINE_MARGIN_SECONDS: Final = 1.0


class ConfirmedChannel(Protocol):
    """What :class:`Quarantine` needs from :class:`~payments.adapters.rabbit.ConfirmedPublisher`."""

    async def publish(self, route: Route, message: aio_pika.Message) -> None: ...

    async def close(self) -> None: ...


class Quarantine:
    """Publishes ``invalid.message`` diagnostics; never the original bytes or headers."""

    def __init__(self, channel: ConfirmedChannel, deadline: float) -> None:
        if deadline <= 0:
            raise ValueError("quarantine deadline must be positive")
        self._channel = channel
        self._deadline = deadline

    @classmethod
    async def open(cls, connection: AbstractConnection, publish_timeout: float) -> Quarantine:
        """A dedicated confirmed channel on ``connection``; not shared with the outbox loop."""
        channel = await ConfirmedPublisher.open(connection, publish_timeout)
        return cls(channel, publish_timeout + DEADLINE_MARGIN_SECONDS)

    async def close(self) -> None:
        await self._channel.close()

    async def publish(self, envelope: InvalidMessageEnvelope) -> None:
        """Publish persistently with ``mandatory``; raise ``PublishFailed`` unless confirmed.

        ``message_id`` is ``"sha256:" + body_sha256``, ``type`` is ``invalid.message``; the
        correlation id and the headers of the untrusted original are never copied. A timeout
        may still have queued the message: a later attempt then adds a duplicate with the same
        ``message_id``, which is harmless for a diagnostic record.
        """
        message = quarantine_message(envelope)
        try:
            async with asyncio.timeout(self._deadline):
                await self._channel.publish(QUARANTINE_ROUTE, message)
        except TimeoutError:
            raise PublishFailed(PublishErrorCode.TIMEOUT) from None


class FailureCounter:
    """Consecutive handler failures per message key, bounded in size and age.

    At most ``max_entries`` keys are kept, the least recently failed is forgotten first; a key
    whose last failure is older than ``ttl_seconds`` starts again from zero. Forgetting only
    delays a quarantine, it never causes one: the worst case is a few more paused redeliveries.
    """

    def __init__(
        self,
        *,
        max_entries: int = COUNTER_MAX_ENTRIES,
        ttl_seconds: float = COUNTER_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        self._max_entries = max_entries
        self._ttl = ttl_seconds
        self._clock = clock
        # key -> (failures in a row, time of the last one); ordered by the last failure.
        self._entries: OrderedDict[str, tuple[int, float]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._entries)

    def _expire(self, now: float) -> None:
        while self._entries:
            key, (_count, seen) = next(iter(self._entries.items()))
            if now - seen < self._ttl:
                return
            del self._entries[key]

    def record(self, key: str) -> int:
        """Count one more failure of ``key``; returns the failures in a row, this one included."""
        now = self._clock()
        self._expire(now)
        count = self._entries.pop(key, (0, now))[0] + 1
        self._entries[key] = (count, now)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)
        return count

    def clear(self, key: str) -> None:
        """The message was settled (acked or quarantined): its streak is over."""
        self._entries.pop(key, None)

    def count(self, key: str) -> int:
        entry = self._entries.get(key)
        if entry is None or self._clock() - entry[1] >= self._ttl:
            return 0
        return entry[0]
