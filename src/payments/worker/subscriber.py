"""The single subscriber of ``payments.new`` (spec §5.1, §6.1; plan tasks 5.2, 5.5).

:class:`Subscriber` turns every :class:`~payments.application.tasks.TaskOutcome` into broker
actions, and nothing else decides about an acknowledgement:

* ``ACK`` — ``basic.ack`` of this delivery only.
* ``QUARANTINE`` — publish ``invalid.message`` on the quarantine channel; ack only after a
  confirm without ``basic.return``. Any other result leaves the delivery unacknowledged and
  pauses consumption: the message is never dropped.
* ``RETRY`` — the database is unavailable or a COMMIT is uncertain. No ack, no quarantine;
  consumption pauses and resumes only after a successful database probe.
* ``HANDLER_ERROR`` — an unexpected failure before COMMIT. Counted per ``message_id``; the
  delivery is released and consumption pauses, until the
  :data:`~payments.domain.constants.QUARANTINE_THRESHOLD`-th failure in a row quarantines it
  as ``handler_error`` (ack after the confirm).

A pause is carried out by :meth:`Subscriber.run`, a supervisor task next to the broker: it
cancels the consumer (``basic.cancel``), returns the held delivery to the queue with
``basic.reject(requeue=True)`` — RabbitMQ marks it ``redelivered`` — waits 1, 2, 4… up to
30 seconds, probes the database when required and subscribes again. With ``prefetch=1`` the
unacknowledged delivery already blocks the queue until then, so there is no instant
redelivery loop (§5.1). Every delivery is settled at most once (:class:`Settlement`).

Logs carry ids, reasons and counts only: never the body, headers or exception texts (§7.3).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage
from faststream.rabbit import RabbitBroker, RabbitMessage
from faststream.rabbit.subscriber import RabbitSubscriber

from payments.adapters import rabbit
from payments.adapters.rabbit import PublishFailed
from payments.application.process_task import IncomingMessage
from payments.application.tasks import Disposition, TaskOutcome
from payments.domain.constants import ENVELOPE_VERSION, QUARANTINE_THRESHOLD, QuarantineReason
from payments.domain.messages import InvalidMessageEnvelope, body_sha256
from payments.observability import get_logger
from payments.worker.quarantine import FailureCounter
from payments.worker.subscriber_ports import Consumption, Delivery, QuarantinePublisher

log = get_logger("payments.worker.subscriber")

RESUBSCRIBE_INITIAL_SECONDS: Final = 1.0
RESUBSCRIBE_MAX_SECONDS: Final = 30.0

type TaskHandler = Callable[[IncomingMessage], Awaitable[TaskOutcome]]
type DatabaseProbe = Callable[[], Awaitable[bool]]
type Sleep = Callable[[float], Awaitable[None]]


class RabbitDelivery:
    """:class:`Delivery` over an aio-pika message.

    The AMQP properties are read from the raw message: FastStream fills a missing
    ``correlation_id`` or ``message_id`` of its own ``RabbitMessage`` with a random UUID, which
    would let a forged message without them pass as one that has them.
    """

    def __init__(self, raw: AbstractIncomingMessage) -> None:
        self._raw = raw

    @property
    def message(self) -> IncomingMessage:
        raw = self._raw
        return IncomingMessage(
            body=bytes(raw.body),
            message_id=raw.message_id,
            correlation_id=raw.correlation_id,
            type=raw.type,
            content_type=raw.content_type,
        )

    async def ack(self) -> None:
        await self._raw.ack()

    async def release(self) -> None:
        await self._raw.reject(requeue=True)


class Settlement:
    """Settles a delivery at most once: one ``ack`` or one ``release``, never both.

    The delivery counts as settled as soon as an attempt starts: after a failed ``basic.ack``
    the channel state is unknown, and a second frame for the same delivery tag would close it.
    """

    def __init__(self, delivery: Delivery) -> None:
        self._delivery = delivery
        self._settled = False

    @property
    def delivery(self) -> Delivery:
        return self._delivery

    @property
    def settled(self) -> bool:
        return self._settled

    def _claim(self, action: str) -> bool:
        if self._settled:
            log.error("subscriber.already_settled", reason=action)
            return False
        self._settled = True
        return True

    async def ack(self) -> None:
        """``basic.ack``; a no-op (logged) when already settled. Failures propagate."""
        if self._claim("ack"):
            await self._delivery.ack()

    async def release(self) -> None:
        """Requeue; a failure means the channel is gone and the broker requeued it already."""
        if not self._claim("release"):
            return
        try:
            await self._delivery.release()
        except Exception as exc:  # noqa: BLE001
            log.warning("subscriber.release_failed", error_code=type(exc).__name__)


class Backoff:
    """Resubscribe delays 1, 2, 4… capped at 30 seconds (§6.1 step 6)."""

    def __init__(
        self,
        initial: float = RESUBSCRIBE_INITIAL_SECONDS,
        cap: float = RESUBSCRIBE_MAX_SECONDS,
    ) -> None:
        if initial <= 0 or cap < initial:
            raise ValueError("backoff needs 0 < initial <= cap")
        self._initial = initial
        self._cap = cap
        self._next = initial

    def next(self) -> float:
        delay = self._next
        self._next = min(self._cap, delay * 2)
        return delay

    def reset(self) -> None:
        self._next = self._initial


@dataclass(frozen=True, slots=True)
class _Pause:
    reason: str
    """Safe token: ``storage_unavailable``, ``handler_error``, ``quarantine_unconfirmed`` or
    ``ack_failed``."""
    probe: bool
    """Resume only after the database answers."""


def _counter_key(outcome: TaskOutcome, digest: str) -> str:
    """Failures are counted by the validated ``message_id``, else by the body hash."""
    return str(outcome.message_id) if outcome.message_id is not None else "sha256:" + digest


def _reason(outcome: TaskOutcome) -> QuarantineReason:
    try:
        return QuarantineReason(outcome.reason)
    except ValueError:
        return QuarantineReason.INVALID_ENVELOPE


def _diagnostics(
    outcome: TaskOutcome, reason: QuarantineReason, digest: str
) -> InvalidMessageEnvelope:
    if outcome.quarantine is not None:
        return outcome.quarantine
    # The handler contract says quarantine outcomes carry diagnostics; never drop a message
    # because one did not.
    return InvalidMessageEnvelope.model_validate(
        {
            "version": ENVELOPE_VERSION,
            "reason": reason.value,
            "body_sha256": digest,
            "source_message_id": None if outcome.message_id is None else str(outcome.message_id),
        }
    )


def _log_id(outcome: TaskOutcome, digest: str) -> UUID | str:
    return outcome.message_id if outcome.message_id is not None else "sha256:" + digest


class Subscriber:
    """Maps handler outcomes to ack / quarantine / pause; see the module docstring."""

    def __init__(
        self,
        handle: TaskHandler,
        quarantine: QuarantinePublisher,
        probe: DatabaseProbe,
        *,
        counter: FailureCounter | None = None,
        backoff: Backoff | None = None,
        sleep: Sleep = asyncio.sleep,
        threshold: int = QUARANTINE_THRESHOLD,
    ) -> None:
        if threshold < 1:
            raise ValueError("threshold must be at least 1")
        self._handle = handle
        self._quarantine = quarantine
        self._probe = probe
        self._counter = counter if counter is not None else FailureCounter()
        self._backoff = backoff if backoff is not None else Backoff()
        self._sleep = sleep
        self._threshold = threshold
        self._pause: _Pause | None = None
        self._held: list[Settlement] = []
        self._requested = asyncio.Event()

    @property
    def paused(self) -> bool:
        return self._pause is not None

    # --- deliveries ---------------------------------------------------------------------

    async def on_message(self, message: RabbitMessage) -> None:
        """FastStream entry point (``AckPolicy.MANUAL``, raw message)."""
        await self.deliver(RabbitDelivery(message.raw_message))

    async def deliver(self, delivery: Delivery) -> None:
        settlement = Settlement(delivery)
        if self._pause is not None:
            # Only possible after a reconnect restored the consumer before the supervisor
            # cancelled it: hold the delivery and let the supervisor release it.
            self._held.append(settlement)
            return
        try:
            await self._dispatch(settlement)
        except Exception:  # noqa: BLE001
            # A bug in the mapping itself must not leave the delivery unsettled with the
            # consumer still running: pause like after a handler error and requeue it.
            log.error("subscriber.dispatch_failed", exc=True)  # noqa: TRY400
            self._request_pause(
                settlement, _Pause(QuarantineReason.HANDLER_ERROR.value, probe=False)
            )

    async def _dispatch(self, settlement: Settlement) -> None:
        message = settlement.delivery.message
        digest = body_sha256(message.body)
        outcome = await self._outcome(message, digest)
        match outcome.disposition:
            case Disposition.ACK:
                await self._ack(settlement, outcome, digest)
            case Disposition.QUARANTINE:
                envelope = _diagnostics(outcome, _reason(outcome), digest)
                await self._publish(settlement, envelope, outcome, digest)
            case Disposition.RETRY:
                self._request_pause(settlement, _Pause(outcome.reason, probe=True))
            case _:  # Disposition.HANDLER_ERROR, the only value left
                await self._handler_error(settlement, outcome, digest)

    async def _outcome(self, message: IncomingMessage, digest: str) -> TaskOutcome:
        try:
            return await self._handle(message)
        except Exception:  # noqa: BLE001
            # The handler turns every error into an outcome; one escaping it is a bug of the
            # same kind and goes through the same counter, keyed by the body hash.
            log.error("subscriber.handler_crashed", exc=True, message_id="sha256:" + digest)  # noqa: TRY400
            return TaskOutcome(Disposition.HANDLER_ERROR, QuarantineReason.HANDLER_ERROR.value)

    async def _ack(self, settlement: Settlement, outcome: TaskOutcome, digest: str) -> None:
        try:
            await settlement.ack()
        except Exception as exc:  # noqa: BLE001
            # The channel is gone: the broker requeues the delivery and the stored state makes
            # the redelivery a duplicate. Pause and resubscribe like after any channel loss.
            log.error(  # noqa: TRY400 - the type is enough, frames would be aio-pika's
                "subscriber.ack_failed",
                message_id=_log_id(outcome, digest),
                error_code=type(exc).__name__,
            )
            self._request_pause(settlement, _Pause("ack_failed", probe=False))
            return
        # The message is settled: end its streak under both keys it may have been counted by
        # (an escaped crash counts by the body hash, a handler error by the message id).
        self._counter.clear("sha256:" + digest)
        if outcome.message_id is not None:
            self._counter.clear(str(outcome.message_id))
        self._backoff.reset()

    async def _publish(
        self,
        settlement: Settlement,
        envelope: InvalidMessageEnvelope,
        outcome: TaskOutcome,
        digest: str,
    ) -> None:
        try:
            await self._quarantine.publish(envelope)
        except PublishFailed as exc:
            code: str = exc.code.value
        except Exception as exc:  # noqa: BLE001
            code = type(exc).__name__
            log.error("subscriber.quarantine_error", exc=True, error_code=code)  # noqa: TRY400
        else:
            log.info(
                "subscriber.quarantine_published",
                message_id=envelope.amqp_message_id,
                reason=envelope.reason,
            )
            await self._ack(settlement, outcome, digest)
            return
        # Not confirmed: the original stays unacknowledged and comes back after a pause.
        log.error(
            "subscriber.quarantine_unconfirmed",
            message_id=envelope.amqp_message_id,
            reason=envelope.reason,
            error_code=code,
        )
        self._request_pause(settlement, _Pause("quarantine_unconfirmed", probe=False))

    async def _handler_error(
        self, settlement: Settlement, outcome: TaskOutcome, digest: str
    ) -> None:
        key = _counter_key(outcome, digest)
        count = self._counter.record(key)
        if count < self._threshold:
            log.error(
                "subscriber.handler_error",
                message_id=_log_id(outcome, digest),
                count=count,
                reason=QuarantineReason.HANDLER_ERROR,
            )
            self._request_pause(
                settlement, _Pause(QuarantineReason.HANDLER_ERROR.value, probe=False)
            )
            return
        log.error(
            "subscriber.poison_message",
            message_id=_log_id(outcome, digest),
            count=count,
            reason=QuarantineReason.HANDLER_ERROR,
        )
        envelope = _diagnostics(outcome, QuarantineReason.HANDLER_ERROR, digest)
        await self._publish(settlement, envelope, outcome, digest)

    def _request_pause(self, settlement: Settlement, pause: _Pause) -> None:
        if not settlement.settled:
            self._held.append(settlement)
        current = self._pause
        if current is None:
            self._pause = pause
        elif pause.probe and not current.probe:
            self._pause = _Pause(pause.reason, probe=True)
        self._requested.set()

    # --- supervisor ---------------------------------------------------------------------

    async def run(self, consumption: Consumption) -> None:
        """Carry out pause requests until cancelled; start it next to the broker.

        Cancellation propagates at any point. Deliveries still held then are released when
        the broker closes the channel on shutdown.
        """
        while True:
            pause = await self._next_pause()
            await self._stop(consumption)
            await self._release_held()
            await self._recover(pause)
            await self._release_held()
            self._pause = None
            await self._start(consumption)

    async def _next_pause(self) -> _Pause:
        while self._pause is None:
            self._requested.clear()
            await self._requested.wait()
        return self._pause

    async def _stop(self, consumption: Consumption) -> None:
        try:
            await consumption.stop()
        except Exception as exc:  # noqa: BLE001
            log.error("subscriber.stop_failed", exc=True, error_code=type(exc).__name__)  # noqa: TRY400

    async def _release_held(self) -> None:
        held, self._held = self._held, []
        for settlement in held:
            await settlement.release()

    async def _recover(self, pause: _Pause) -> None:
        while True:
            delay = self._backoff.next()
            log.warning("subscriber.paused", reason=pause.reason, delay_seconds=delay)
            await self._sleep(delay)
            if not pause.probe or await self._database_ready():
                return

    async def _database_ready(self) -> bool:
        try:
            ready = await self._probe()
        except Exception as exc:  # noqa: BLE001
            log.warning("subscriber.probe_failed", error_code=type(exc).__name__)
            return False
        if not ready:
            log.warning("subscriber.probe_failed", error_code="not_ready")
        return ready

    async def _start(self, consumption: Consumption) -> None:
        while True:
            try:
                await consumption.start()
            except Exception as exc:  # noqa: BLE001
                delay = self._backoff.next()
                log.error(  # noqa: TRY400 - a broker outage, logged by type and retried
                    "subscriber.resubscribe_failed",
                    error_code=type(exc).__name__,
                    delay_seconds=delay,
                )
                await self._sleep(delay)
                continue
            log.info("subscriber.resumed")
            return


def attach(broker: RabbitBroker, subscriber: Subscriber) -> RabbitSubscriber:
    """Register the one subscription; pass the result to :meth:`Subscriber.run`."""
    return rabbit.subscribe_work_queue(broker, subscriber.on_message)
