"""Quarantine publishing and the poison counter (spec §5.1, §6.1)."""

from __future__ import annotations

import asyncio
import hashlib
from typing import Any, cast

import aio_pika
import pytest
from aio_pika.abc import AbstractConnection

from payments.adapters.rabbit import (
    QUARANTINE_ROUTE,
    ConfirmedPublisher,
    PublishErrorCode,
    PublishFailed,
    Route,
)
from payments.domain.constants import ENVELOPE_VERSION, QUARANTINE_THRESHOLD
from payments.domain.messages import InvalidMessageEnvelope
from payments.worker import quarantine as module
from payments.worker.quarantine import FailureCounter, Quarantine

pytestmark = pytest.mark.unit

DIGEST = hashlib.sha256(b"original").hexdigest()


def envelope(source: str | None = None) -> InvalidMessageEnvelope:
    return InvalidMessageEnvelope.model_validate(
        {
            "version": ENVELOPE_VERSION,
            "reason": "handler_error" if source else "invalid_envelope",
            "body_sha256": DIGEST,
            "source_message_id": source,
        }
    )


class _Channel:
    def __init__(self, error: Exception | None = None, hang: bool = False) -> None:
        self.error = error
        self.hang = hang
        self.sent: list[tuple[Route, aio_pika.Message]] = []
        self.closed = False

    async def publish(self, route: Route, message: aio_pika.Message) -> None:
        if self.hang:
            await asyncio.Event().wait()
        if self.error is not None:
            raise self.error
        self.sent.append((route, message))

    async def close(self) -> None:
        self.closed = True


@pytest.mark.case("MQ-04")
async def test_publishes_diagnostics_to_the_dlq_with_hash_id() -> None:
    channel = _Channel()
    quarantine = Quarantine(channel, deadline=1)
    source = "019b1a2c-3d50-7a1b-8c2d-3e4f5a6b7c8d"
    await quarantine.publish(envelope(source))
    [(route, message)] = channel.sent
    assert route == QUARANTINE_ROUTE
    assert route.exchange == "payments.dead"
    assert route.routing_key == "payments.failed"
    assert message.message_id == "sha256:" + DIGEST
    assert message.type == "invalid.message"
    assert message.correlation_id is None
    assert not message.headers
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert message.content_type == "application/json"
    assert b"original" not in message.body
    assert message.body == envelope(source).to_bytes()


@pytest.mark.case("MQ-06")
@pytest.mark.parametrize("code", list(PublishErrorCode))
async def test_publish_failure_propagates(code: PublishErrorCode) -> None:
    quarantine = Quarantine(_Channel(PublishFailed(code)), deadline=1)
    with pytest.raises(PublishFailed) as caught:
        await quarantine.publish(envelope())
    assert caught.value.code is code


@pytest.mark.case("MQ-06")
async def test_hung_publish_is_a_timeout() -> None:
    quarantine = Quarantine(_Channel(hang=True), deadline=0.01)
    with pytest.raises(PublishFailed) as caught:
        await quarantine.publish(envelope())
    assert caught.value.code is PublishErrorCode.TIMEOUT


@pytest.mark.parametrize("deadline", [0, -1])
def test_deadline_must_be_positive(deadline: float) -> None:
    with pytest.raises(ValueError, match=r"^quarantine deadline must be positive$"):
        Quarantine(_Channel(), deadline)


async def test_open_uses_a_dedicated_confirmed_channel() -> None:
    opened: list[dict[str, Any]] = []
    channel = _Channel()

    class _Connection:
        async def channel(self, **kwargs: Any) -> _Channel:
            opened.append(kwargs)
            return channel

    quarantine = await Quarantine.open(cast(AbstractConnection, _Connection()), 5)
    assert opened == [{"publisher_confirms": True, "on_return_raises": True}]
    assert isinstance(quarantine._channel, ConfirmedPublisher)
    assert quarantine._deadline == 5 + module.DEADLINE_MARGIN_SECONDS
    await quarantine.close()
    assert channel.closed


# --- FailureCounter ---------------------------------------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.mark.case("MQ-10")
def test_counts_consecutive_failures_per_key() -> None:
    counter = FailureCounter()
    assert [counter.record("a") for _ in range(QUARANTINE_THRESHOLD)] == [1, 2, 3, 4, 5]
    assert counter.record("b") == 1
    assert counter.count("a") == 5
    counter.clear("a")
    counter.clear("missing")
    assert counter.count("a") == 0
    assert counter.record("a") == 1
    assert len(counter) == 2


def test_entries_expire_after_ttl() -> None:
    clock = Clock()
    counter = FailureCounter(ttl_seconds=60, clock=clock)
    counter.record("old")
    clock.now += 30
    counter.record("new")
    clock.now += 29.9
    assert counter.count("old") == 1
    clock.now += 0.1
    assert counter.count("old") == 0
    assert counter.count("new") == 1
    # The next failure of any key drops expired entries and restarts the old streak.
    assert counter.record("old") == 1
    assert len(counter) == 2
    clock.now += 60
    counter.record("other")
    assert len(counter) == 1


def test_size_is_bounded_least_recent_first() -> None:
    counter = FailureCounter(max_entries=2)
    counter.record("a")
    counter.record("b")
    counter.record("a")
    counter.record("c")
    assert len(counter) == 2
    assert counter.count("b") == 0
    assert (counter.count("a"), counter.count("c")) == (2, 1)


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"max_entries": 0}, "max_entries must be at least 1"),
        ({"ttl_seconds": 0}, "ttl_seconds must be positive"),
        ({"ttl_seconds": -1}, "ttl_seconds must be positive"),
    ],
)
def test_counter_rejects_bad_bounds(kwargs: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=f"^{match}$"):
        FailureCounter(**kwargs)


def test_smallest_counter_keeps_one_key_for_a_short_time() -> None:
    now = [0.0]
    counter = FailureCounter(max_entries=1, ttl_seconds=0.5, clock=lambda: now[0])
    assert counter.record("a") == 1
    assert counter.record("a") == 2
    now[0] = 0.4
    assert counter.count("a") == 2
    now[0] = 0.9
    assert counter.count("a") == 0


def test_defaults() -> None:
    assert module.COUNTER_MAX_ENTRIES == 1024
    assert module.COUNTER_TTL_SECONDS == 3600.0
