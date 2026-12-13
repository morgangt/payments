"""What the subscriber and the quarantine need from the broker (spec §5.1, §6.1).

Kept apart from :mod:`payments.worker.subscriber` and :mod:`payments.worker.quarantine`:
coverage excludes ``Protocol`` bodies, and the coverage gate requires the critical modules
themselves to have no excluded lines.
"""

from __future__ import annotations

from typing import Protocol

import aio_pika

from payments.adapters.rabbit import Route
from payments.application.process_task import IncomingMessage
from payments.domain.messages import InvalidMessageEnvelope


class Delivery(Protocol):
    """One unacknowledged delivery of ``payments.new``."""

    @property
    def message(self) -> IncomingMessage: ...

    @property
    def body(self) -> bytes:
        """The raw body alone, for when the properties cannot be read."""
        ...

    async def ack(self) -> None: ...

    async def release(self) -> None:
        """Return the delivery to the queue (``basic.reject`` with ``requeue``)."""
        ...


class Consumption(Protocol):
    """The subscription itself; satisfied by FastStream's ``RabbitSubscriber``."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


class QuarantinePublisher(Protocol):
    """Satisfied by :class:`~payments.worker.quarantine.Quarantine`."""

    async def publish(self, envelope: InvalidMessageEnvelope) -> None:
        """Return only after a confirm without ``basic.return``; raise otherwise."""
        ...


class ConfirmedChannel(Protocol):
    """What the quarantine needs from :class:`~payments.adapters.rabbit.ConfirmedPublisher`."""

    async def publish(self, route: Route, message: aio_pika.Message) -> None: ...

    async def close(self) -> None: ...
