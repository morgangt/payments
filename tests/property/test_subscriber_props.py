"""Invariants of the subscriber's acknowledgement rules for arbitrary outcome sequences.

One message is delivered again and again; each delivery gets an arbitrary handler outcome and
an arbitrary quarantine result. Whatever the sequence, a delivery is settled exactly once, an
ack of a quarantined message always follows a confirmed publish, a database outage is never
acked or quarantined, and a poison message is quarantined exactly at the threshold.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
from typing import Literal
from uuid import UUID, uuid7

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.adapters.rabbit import PublishErrorCode, PublishFailed
from payments.application.process_task import IncomingMessage
from payments.application.tasks import TaskOutcome
from payments.domain.constants import QUARANTINE_THRESHOLD, QuarantineReason
from payments.worker.quarantine import FailureCounter
from payments.worker.subscriber import Backoff, Subscriber
from tests.worker_fakes import (
    Events,
    FakeConsumption,
    FakeDelivery,
    FakeQuarantine,
    FakeSleep,
    ScriptedProbe,
    until,
)

pytestmark = pytest.mark.property

type Kind = Literal["ack", "quarantine", "retry", "handler_error"]

BODY = b'{"opaque": true}'
DIGEST = hashlib.sha256(BODY).hexdigest()

steps = st.lists(
    st.tuples(st.sampled_from(["ack", "quarantine", "retry", "handler_error"]), st.booleans()),
    min_size=1,
    max_size=25,
)


def _outcome(kind: Kind, message_id: UUID) -> TaskOutcome:
    match kind:
        case "ack":
            return TaskOutcome.ack("handled", message_id)
        case "quarantine":
            # Untrusted body: no message id, so it is not the handler-error streak's key.
            return TaskOutcome.quarantined(QuarantineReason.INVALID_ENVELOPE, DIGEST)
        case "retry":
            return TaskOutcome.retry(message_id)
        case "handler_error":
            return TaskOutcome.handler_error(DIGEST, message_id)


async def _drive(plan: list[tuple[Kind, bool]]) -> list[tuple[Kind, bool, list[str]]]:
    message_id = uuid7()
    current: list[TaskOutcome] = []

    async def handle(_message: IncomingMessage) -> TaskOutcome:
        return current[0]

    trace: list[tuple[Kind, bool, list[str]]] = []
    events: Events = []
    quarantine = FakeQuarantine(events)
    consumption = FakeConsumption(events)
    subscriber = Subscriber(
        handle,
        quarantine,
        ScriptedProbe(events),
        counter=FailureCounter(),
        backoff=Backoff(),
        sleep=FakeSleep(events),
    )
    supervisor = asyncio.create_task(subscriber.run(consumption))
    try:
        for kind, confirmed in plan:
            current[:] = [_outcome(kind, message_id)]
            quarantine.errors = [None if confirmed else PublishFailed(PublishErrorCode.RETURNED)]
            delivery = FakeDelivery(IncomingMessage(BODY, None, None, None, None), events)
            start = len(events)
            await subscriber.deliver(delivery)
            await until(lambda: not subscriber.paused and consumption.running)
            assert delivery.acks + delivery.releases == 1
            trace.append((kind, confirmed, events[start:]))
    finally:
        supervisor.cancel()
        with pytest.raises(asyncio.CancelledError):
            await supervisor
    return trace


def _settles(events: list[str]) -> list[str]:
    return [e for e in events if e in {"ack", "release", "publish"}]


@given(steps)
def test_every_delivery_follows_the_rules(plan: list[tuple[Kind, bool]]) -> None:
    trace = asyncio.run(_drive(plan))
    streak = 0
    for kind, confirmed, events in trace:
        settles = _settles(events)
        if kind == "ack":
            assert settles == ["ack"]
            streak = 0
        elif kind == "retry":
            assert settles == ["release"]
            assert "probe" in events
        elif kind == "quarantine":
            assert settles == (["publish", "ack"] if confirmed else ["publish", "release"])
        else:
            streak += 1
            if streak < QUARANTINE_THRESHOLD:
                assert settles == ["release"]
            elif confirmed:
                assert settles == ["publish", "ack"]
                streak = 0
            else:
                assert settles == ["publish", "release"]
        if "release" in settles:
            # Consumption is cancelled before the delivery goes back to the queue.
            assert events.index("stop") < events.index("release")
            assert events[-1] == "start"


@given(
    st.lists(
        st.one_of(
            st.tuples(st.just("record"), st.integers(0, 6)),
            st.tuples(st.just("clear"), st.integers(0, 6)),
            st.tuples(st.just("advance"), st.integers(0, 40)),
        ),
        max_size=60,
    ),
    st.integers(1, 4),
)
def test_failure_counter_matches_a_reference_model(
    ops: list[tuple[str, int]], max_entries: int
) -> None:
    now = [0.0]
    ttl = 30.0
    counter = FailureCounter(max_entries=max_entries, ttl_seconds=ttl, clock=lambda: now[0])
    model: dict[str, tuple[int, float]] = {}
    for op, value in ops:
        key = f"k{value}"
        if op == "advance":
            now[0] += value
            continue
        if op == "clear":
            counter.clear(key)
            model.pop(key, None)
            continue
        model = {k: v for k, v in model.items() if now[0] - v[1] < ttl}
        expected = model.pop(key, (0, 0.0))[0] + 1
        model[key] = (expected, now[0])
        while len(model) > max_entries:
            del model[next(iter(model))]
        assert counter.record(key) == expected
        assert len(counter) <= max_entries
    for key, (count, seen) in model.items():
        assert counter.count(key) == (count if now[0] - seen < ttl else 0)


@given(st.floats(0.001, 10), st.floats(0, 100), st.integers(1, 40))
def test_backoff_doubles_up_to_the_cap(initial: float, extra: float, n: int) -> None:
    cap = initial + extra
    backoff = Backoff(initial, cap)
    delays = [backoff.next() for _ in range(n)]
    assert delays[0] == initial
    assert all(initial <= d <= cap for d in delays)
    assert all(b == min(cap, a * 2) for a, b in itertools.pairwise(delays))
