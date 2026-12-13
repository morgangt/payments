"""What the Publisher loop needs from the outbox, the broker and the wake-up (spec §5.3).

Kept apart from :mod:`payments.worker.publisher`: coverage excludes ``Protocol`` bodies, and
the coverage gate requires the critical module itself to have no excluded lines.
"""

from __future__ import annotations

from typing import Protocol

import aio_pika

from payments.adapters.rabbit import Route
from payments.db.listen import WakeReason
from payments.db.outbox import ClaimedTask, Lease, PublishFailure


class OutboxPort(Protocol):
    """The lease operations of :class:`payments.db.outbox.OutboxStore` the loop uses."""

    async def claim_next(self) -> ClaimedTask | None: ...

    async def mark_published(self, lease: Lease) -> bool: ...

    async def record_failure(self, lease: Lease, failure: PublishFailure) -> float | None: ...

    async def release(self, lease: Lease) -> bool: ...

    @property
    def lease_seconds(self) -> int: ...


class PublishPort(Protocol):
    """:class:`payments.adapters.rabbit.ConfirmedPublisher`: ack or :class:`PublishFailed`."""

    async def publish(self, route: Route, message: aio_pika.Message) -> None: ...


class WakeupPort(Protocol):
    """:class:`payments.db.listen.Wakeup`."""

    async def wait(self) -> WakeReason: ...

    def notify(self) -> None: ...
