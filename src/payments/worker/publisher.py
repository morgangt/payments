"""The Publisher loop: outbox rows to RabbitMQ with confirms (spec §5.3, §2.2, §6.4, §7.3).

One iteration of :meth:`Publisher.run`:

0. Wait on :class:`~payments.db.listen.Wakeup`: a ``NOTIFY outbox_ready`` ends the wait at
   once, the ``OUTBOX_POLL_MS`` timer bounds it (delayed rows, lost notifications, LISTEN
   reconnects).
1. Drain: claim one due row after another (:meth:`OutboxStore.claim_next`, a short
   transaction of its own) until nothing is due, without pausing between rows.
2. Build the AMQP message from the stored, re-verified envelope only (§5.2) and publish it
   persistently with ``mandatory``, confirms and ``basic.return`` detection.
3. ``basic.ack`` without a return: ``published_at`` via :meth:`OutboxStore.mark_published`.
   Anything else — return, nack, timeout, missing exchange, broker unavailable, an unknown
   outcome — :meth:`OutboxStore.record_failure` with a safe code, which drops the lease and
   moves ``publish_after`` by the transport backoff. Transport retries are unlimited and never
   touch the business ``attempt``. Every closing UPDATE matches ``id`` and the lease token;
   a lost lease is logged and the loop goes on.

**Lease and deadline.** The publish is bounded by ``PUBLISH_TIMEOUT_SECONDS`` in the adapter
and, around it, by :data:`PUBLISH_DEADLINE_GRACE_SECONDS` more in this loop, so it ends well
inside the lease: the constructor requires the store's ``lease ≥ timeout + 10`` (the same
ratio the settings enforce), which leaves at least nine seconds for the closing UPDATE. The
lease is therefore never extended. A closing UPDATE that still comes after the lease expired
changes nothing (0 rows, logged as ``lease_lost``): the row stays unpublished and is published
again later with the same ``message_id``. The worst case is a duplicate in the queue, which
the consumer drops by ``handled_at`` (§6.4, FLT-02).

**Broker-level failures** (unavailable, timeout, unknown outcome, write access refused) end
the drain: the next row is tried at the next wake-up instead of hammering a broker that is
down. Route-level failures (return, nack, missing exchange) do not, other rows may still be
routable. After a return or a missing exchange the topology is declared again before the next
claim, at most once per :data:`TOPOLOGY_HEAL_INTERVAL_SECONDS` and until it succeeds or any
publish (whatever its route) is acknowledged, so a lost binding or exchange heals by itself
(§5.1). A failed declaration, whatever the error
(a reconnecting connection raises plain ``RuntimeError``), is logged and never ends the loop.

**Storage unavailable.** A database failure pauses the loop with a growing delay capped at
:data:`STORAGE_BACKOFF_CAP_SECONDS` — no hot loop, and short enough to keep the heartbeat
fresh.

**Heartbeat.** :attr:`Publisher.last_heartbeat` (monotonic seconds) and the optional
``heartbeat`` callable are updated on every wake-up and every row, also when nothing is due,
for the worker health check (§7.3, §8.4).

**Stop.** :meth:`Publisher.request_stop` stops claiming; :meth:`Publisher.stop` waits for the
in-flight row for at most the grace period and then cancels the loop. A publish interrupted by
cancellation releases its lease (best effort) and the cancellation propagates.

**Cancellation is told apart by** ``Task.cancelling()``: aiormq also completes a pending confirm
with ``CancelledError`` when it closes a connection, and that is a transport failure of unknown
outcome, not a request to stop. Only when this task is being cancelled does a
``CancelledError`` propagate; otherwise it is recorded like any other unknown outcome.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from payments.adapters.rabbit import (
    InvalidMessage,
    PublishErrorCode,
    PublishFailed,
    TopologyError,
    route_for,
    task_message,
)
from payments.db.outbox import (
    ClaimedTask,
    CorruptTask,
    Lease,
    OutboxStorageError,
    PublishFailure,
    StorageErrorCode,
)
from payments.observability import Logger, get_logger
from payments.worker.publisher_ports import OutboxPort, PublishPort, WakeupPort

log = get_logger("payments.worker.publisher")

PUBLISH_DEADLINE_GRACE_SECONDS: Final = 1.0
LEASE_MARGIN_SECONDS: Final = 10.0  # spec §5.3: OUTBOX_LEASE_SECONDS ≥ timeout + 10
RELEASE_TIMEOUT_SECONDS: Final = 3.0
TOPOLOGY_HEAL_INTERVAL_SECONDS: Final = 10.0
STORAGE_BACKOFF_BASE_SECONDS: Final = 0.5
STORAGE_BACKOFF_CAP_SECONDS: Final = 5.0
_STORAGE_MAX_EXPONENT: Final = 4  # 0.5 · 2^4 = 8 > 5: larger exponents only grow the number


type HealTopology = Callable[[], Awaitable[None]]
type Heartbeat = Callable[[], None]
type Clock = Callable[[], float]
type StorageBackoff = Callable[[int], float]


class Outcome(StrEnum):
    """Result of one :meth:`Publisher.step`."""

    IDLE = "idle"  # nothing due
    PUBLISHED = "published"
    FAILED = "failed"  # route-level failure, recorded; other rows may still go through
    BROKER_DOWN = "broker_down"  # broker-level failure, recorded; wait for the next wake-up
    LEASE_LOST = "lease_lost"
    CORRUPT = "corrupt"
    STORAGE_DOWN = "storage_down"


_FAILURES: Final[Mapping[PublishErrorCode, PublishFailure]] = MappingProxyType(
    {
        PublishErrorCode.RETURNED: PublishFailure.RETURNED,
        PublishErrorCode.NACKED: PublishFailure.NACK,
        PublishErrorCode.TIMEOUT: PublishFailure.TIMEOUT,
        PublishErrorCode.NO_EXCHANGE: PublishFailure.NO_EXCHANGE,
        PublishErrorCode.ACCESS_REFUSED: PublishFailure.ACCESS_REFUSED,
        PublishErrorCode.UNAVAILABLE: PublishFailure.BROKER_UNAVAILABLE,
    }
)
# A refused write permission holds for the account, not for one row: wait like for an outage.
_BROKER_DOWN: Final = frozenset(
    {
        PublishFailure.BROKER_UNAVAILABLE,
        PublishFailure.TIMEOUT,
        PublishFailure.UNCONFIRMED,
        PublishFailure.ACCESS_REFUSED,
    }
)
_TOPOLOGY_SUSPECT: Final = frozenset({PublishFailure.RETURNED, PublishFailure.NO_EXCHANGE})


def being_cancelled() -> bool:
    """``True`` if the current task has a pending cancellation request (stop, shutdown).

    A ``CancelledError`` raised while this is ``False`` came from a library future, not from
    anyone cancelling us.
    """
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def failure_for(code: PublishErrorCode) -> PublishFailure:
    """The ``last_publish_error`` code stored for an adapter failure."""
    return _FAILURES[code]


def storage_backoff_seconds(failures: int) -> float:
    """``min(5, 0.5 · 2^(failures−1))`` seconds: 0.5, 1, 2, 4, 5, 5…"""
    if failures < 1:
        raise ValueError("failures starts at 1")
    exponent = min(failures - 1, _STORAGE_MAX_EXPONENT)
    return min(STORAGE_BACKOFF_CAP_SECONDS, STORAGE_BACKOFF_BASE_SECONDS * (1 << exponent))


class Publisher:
    """The sequential Publisher of one worker process (§5.3)."""

    def __init__(
        self,
        store: OutboxPort,
        publisher: PublishPort,
        wakeup: WakeupPort,
        *,
        publish_timeout: float,
        heal_topology: HealTopology | None = None,
        heartbeat: Heartbeat | None = None,
        clock: Clock = time.monotonic,
        storage_backoff: StorageBackoff = storage_backoff_seconds,
        heal_interval: float = TOPOLOGY_HEAL_INTERVAL_SECONDS,
        logger: Logger = log,
    ) -> None:
        if publish_timeout <= 0:
            raise ValueError("publish_timeout must be positive")
        if store.lease_seconds < publish_timeout + LEASE_MARGIN_SECONDS:
            raise ValueError("the store's lease_seconds must be >= publish_timeout + 10")
        self._store = store
        self._publisher = publisher
        self._wakeup = wakeup
        self._timeout = publish_timeout
        self._deadline = publish_timeout + PUBLISH_DEADLINE_GRACE_SECONDS
        self._heal = heal_topology
        self._heartbeat = heartbeat
        self._clock = clock
        self._storage_backoff = storage_backoff
        self._heal_interval = heal_interval
        self._log = logger
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._last_heartbeat: float | None = None
        self._storage_failures = 0
        self._topology_suspect = False
        self._last_heal: float | None = None

    # --- state for the health check -------------------------------------------------------

    @property
    def last_heartbeat(self) -> float | None:
        """Monotonic time of the last iteration; ``None`` before the loop started."""
        return self._last_heartbeat

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    def _beat(self) -> None:
        self._last_heartbeat = self._clock()
        if self._heartbeat is None:
            return
        try:
            self._heartbeat()
        except Exception:  # noqa: BLE001 - a failing sink must not stop publishing
            self._log.error("publisher.heartbeat_failed", exc=True, component="publisher")

    # --- lifecycle ------------------------------------------------------------------------

    async def run(self) -> None:
        """Publish until :meth:`request_stop` or cancellation; unexpected errors propagate.

        Run it as a task of its own (the supervisor does): a ``CancelledError`` is told apart
        from a transport failure by :func:`being_cancelled`, which looks at the current task,
        so a caller that awaits ``run()`` inline and is cancelled for its own reasons would
        stop the loop as well.
        """
        if self._task is not None:
            raise RuntimeError("the publisher is already running")
        self._task = asyncio.current_task()
        self._log.info("publisher.started", component="publisher", state="running")
        try:
            while not self._stop.is_set():
                await self._drain()
                if self._stop.is_set():
                    break
                await self._wakeup.wait()
                self._beat()
        except Exception:
            self._log.error("publisher.crashed", exc=True, component="publisher")
            raise
        finally:
            self._task = None
            self._log.info("publisher.stopped", component="publisher", state="stopped")

    def request_stop(self) -> None:
        """Stop claiming new rows; the row in flight is finished."""
        self._stop.set()
        self._wakeup.notify()

    async def stop(self, grace_seconds: float) -> None:
        """Request a stop and wait up to ``grace_seconds``; then cancel the loop."""
        self.request_stop()
        task = self._task
        if task is None or task is asyncio.current_task():
            # Not running, or called from the loop itself: it ends after the current row.
            return
        done, _pending = await asyncio.wait({task}, timeout=grace_seconds)
        if done:
            return
        self._log.warning("publisher.stop_timeout", component="publisher", state="cancelled")
        task.cancel()
        await asyncio.wait({task})

    # --- one row --------------------------------------------------------------------------

    async def _drain(self) -> None:
        while not self._stop.is_set():
            self._beat()
            if await self.step() in (Outcome.IDLE, Outcome.BROKER_DOWN):
                return

    async def step(self) -> Outcome:
        """Claim one due row and publish it; never raises for an expected failure."""
        await self._heal_topology()
        try:
            task = await self._store.claim_next()
        except CorruptTask as exc:
            # Already released with a backoff and logged by the store.
            self._log.warning("publisher.corrupt_task", message_id=exc.outbox_id)
            return Outcome.CORRUPT
        except OutboxStorageError as exc:
            return await self._storage_unavailable(exc, "claim")
        self._storage_failures = 0
        if task is None:
            return Outcome.IDLE
        if task.delayed:
            self._log.warning(
                "publisher.delayed",
                **_ids(task),
                lag_seconds=round(task.overdue_seconds, 3),
            )
        return await self._publish(task)

    async def _publish(self, task: ClaimedTask) -> Outcome:
        try:
            route = route_for(task.kind)
        except KeyError:
            self._log.error("publisher.unroutable_kind", **_ids(task))
            return await self._failed(task, PublishFailure.UNROUTABLE_KIND)
        try:
            # From the stored, verified envelope only; never from anything received.
            message = task_message(task.envelope, task.request_id)
        except ValueError:
            self._log.error("publisher.invalid_task", **_ids(task))
            return await self._failed(task, PublishFailure.INVALID_TASK)
        started = self._clock()
        try:
            async with asyncio.timeout(self._deadline):
                await self._publisher.publish(route, message)
        except PublishFailed as exc:
            failure = failure_for(exc.code)
        except TimeoutError:
            failure = PublishFailure.TIMEOUT
        except InvalidMessage:
            # Refused before anything was sent (a message without its required properties
            # or over the size limit): the stored task is at fault, not the broker. Any other
            # ValueError comes from the client library and stays an unknown outcome below.
            self._log.error("publisher.invalid_task", **_ids(task))
            failure = PublishFailure.INVALID_TASK
        except asyncio.CancelledError:
            if being_cancelled():
                await self._release(task.lease)
                raise
            # From the transport (a closed connection rejects pending confirms this way).
            self._log.warning("publisher.publish_error", **_ids(task), error_code="CancelledError")
            failure = PublishFailure.UNCONFIRMED
        except Exception:  # noqa: BLE001 - logged and recorded as an unknown outcome
            # Outcome unknown: the message may be queued; the consumer drops a duplicate.
            self._log.error("publisher.publish_error", exc=True, **_ids(task))
            failure = PublishFailure.UNCONFIRMED
        else:
            return await self._published(task, started)
        return await self._failed(task, failure)

    async def _published(self, task: ClaimedTask, started: float) -> Outcome:
        # Any acknowledged publish, on any route, ends the suspicion: the connection and the
        # exchanges answer. A lost binding of the other route shows up again on its next row.
        self._topology_suspect = False
        duration_ms = round((self._clock() - started) * 1000, 3)
        try:
            owned = await self._store.mark_published(task.lease)
        except OutboxStorageError as exc:
            # Queued but not marked: the lease expires and the row is published again with
            # the same message_id (§6.4).
            return await self._storage_unavailable(exc, "mark_published")
        if not owned:
            self._log.warning("publisher.lease_lost", **_ids(task), reason="mark_published")
            return Outcome.LEASE_LOST
        self._log.info("publisher.published", **_ids(task), duration_ms=duration_ms)
        return Outcome.PUBLISHED

    async def _failed(self, task: ClaimedTask, failure: PublishFailure) -> Outcome:
        if failure in _TOPOLOGY_SUSPECT:
            self._topology_suspect = True
        try:
            delay = await self._store.record_failure(task.lease, failure)
        except OutboxStorageError as exc:
            # The lease expires by itself and the row is retried then (§5.3 step 5).
            return await self._storage_unavailable(exc, "record_failure")
        if delay is None:
            self._log.warning("publisher.lease_lost", **_ids(task), reason="record_failure")
            return Outcome.LEASE_LOST
        self._log.warning(
            "publisher.publish_failed",
            **_ids(task),
            error_code=failure.value,
            delay_seconds=delay,
        )
        return Outcome.BROKER_DOWN if failure in _BROKER_DOWN else Outcome.FAILED

    async def _release(self, lease: Lease) -> None:
        """Give the row back on cancellation; if that fails the lease expires by itself."""
        try:
            async with asyncio.timeout(RELEASE_TIMEOUT_SECONDS):
                released = await self._store.release(lease)
        except OutboxStorageError as exc:
            self._release_failed(lease, exc.code.value)
            return
        except TimeoutError:
            self._release_failed(lease, "release_timeout")
            return
        except Exception as exc:  # noqa: BLE001 - must not replace the cancellation
            self._release_failed(lease, type(exc).__name__)
            return
        self._log.info(
            "publisher.released",
            message_id=lease.outbox_id,
            publish_attempts=lease.publish_attempts,
            state="released" if released else "lease_lost",
        )

    def _release_failed(self, lease: Lease, code: str) -> None:
        self._log.warning("publisher.release_failed", message_id=lease.outbox_id, error_code=code)

    # --- degraded dependencies ------------------------------------------------------------

    async def _storage_unavailable(self, exc: OutboxStorageError, action: str) -> Outcome:
        self._storage_failures += 1
        delay = self._storage_backoff(self._storage_failures)
        # Backed off like any other, but a fault of the server itself (58000, 58030) is an
        # ERROR an operator must see while it lasts, as in the API and the worker's storage.
        server_fault = exc.code is StorageErrorCode.SERVER_FAULT
        (self._log.error if server_fault else self._log.warning)(
            "publisher.storage_unavailable",
            component="publisher",
            error_code=exc.code.value,
            reason=action,
            count=self._storage_failures,
            delay_seconds=delay,
        )
        await self._pause(delay)
        return Outcome.STORAGE_DOWN

    async def _pause(self, seconds: float) -> None:
        """Sleep ``seconds`` unless a stop is requested first."""
        try:
            async with asyncio.timeout(seconds):
                await self._stop.wait()
        except TimeoutError:
            return

    async def _heal_topology(self) -> None:
        """Declare the topology again after a return or a missing exchange (rate-limited)."""
        if not self._topology_suspect or self._heal is None:
            return
        now = self._clock()
        if self._last_heal is not None and now - self._last_heal < self._heal_interval:
            return
        self._last_heal = now
        try:
            async with asyncio.timeout(self._timeout):
                await self._heal()
        except TopologyError as exc:
            # PRECONDITION_FAILED or no permission: an operator must act; keep retrying.
            self._log.error(
                "publisher.topology_heal_failed", component=exc.component, error_code=exc.code
            )
            return
        except asyncio.CancelledError:
            if being_cancelled():
                raise
            self._heal_failed("CancelledError")
            return
        except Exception as exc:  # noqa: BLE001 - a broker outage must not end the loop
            # AMQP and socket errors, TimeoutError, and RuntimeError("Connection was not
            # opened") from a robust connection that is reconnecting. Only the class is logged.
            self._heal_failed(type(exc).__name__)
            return
        self._topology_suspect = False
        self._log.info("publisher.topology_declared", component="topology")

    def _heal_failed(self, code: str) -> None:
        self._log.warning("publisher.topology_heal_failed", component="topology", error_code=code)


def _ids(task: ClaimedTask) -> dict[str, Any]:
    """Correlation fields of a row (§2.3, §7.3); nothing from the payload beyond its ids."""
    return {
        "message_id": task.outbox_id,
        "payment_id": task.payment_id,
        "request_id": task.request_id,
        "kind": task.kind.value,
        "attempt": task.attempt,
        "publish_attempts": task.lease.publish_attempts,
    }
