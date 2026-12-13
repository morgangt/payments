"""Half a lease and contradictory time fields never reach a row (spec §4.1–§4.3, Appendix D).

Test plan DB-06. The rows are written as the worker role, the one that takes leases and moves
the delivery schedule, on a throwaway database. Every rejected write breaks exactly one rule,
so the constraint PostgreSQL names is the one under test:

* ``outbox``: ``lease_token`` and ``lease_until`` are both set or both empty
  (``ck_lease_pair``); ``publish_after`` is never before ``available_at``
  (``ck_publish_after``);
* ``payments``: the time and ID of the outcome exist exactly for a final payment
  (``ck_final_fields``), ``next_attempt_at`` exactly while a delivery is scheduled or retried
  (``ck_next_attempt``), ``delivered_at`` exactly when it is delivered (``ck_delivered_at``).

The order of timestamps written by different transactions (``published_at`` against
``created_at``, ``handled_at`` against ``published_at`` and so on) is deliberately not a
constraint: Appendix D is the complete list, each value is ``now()`` of the transaction that
writes it, and §4.2 names ``handled_at`` before ``published_at`` as a valid result of a consumer
that overtook the confirm. A CHECK on that order would reject such rows, and any row written
after the server clock stepped back.
"""

from __future__ import annotations

import json
import secrets
from collections.abc import AsyncIterator, Awaitable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid7

import asyncpg
import pytest

from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase
from tests.integration.worker_pg import worker_database

pytestmark = [pytest.mark.integration, pytest.mark.timeout(60)]

T0 = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MICROSECOND = timedelta(microseconds=1)
LEASE = timedelta(seconds=30)


@pytest.fixture(scope="module")
async def database(pg_server: pg.PgServer) -> AsyncIterator[OutboxDatabase]:
    async with worker_database(pg_server) as db:
        yield db


@pytest.fixture
async def worker(database: OutboxDatabase) -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(
        host=database.server.host,
        port=database.server.port,
        user=database.worker,
        password=database.worker_password.get_secret_value(),
        database=database.name,
    )
    try:
        yield connection
    finally:
        await connection.close()


# --- rows ---------------------------------------------------------------------------------

PENDING: Mapping[str, Any] = {
    "status": "pending",
    "process_attempts": 0,
    "processed_at": None,
    "event_id": None,
    "webhook_status": "not_ready",
    "webhook_attempts": 0,
    "next_attempt_at": None,
    "delivered_at": None,
}
SCHEDULED: Mapping[str, Any] = {
    **PENDING,
    "status": "succeeded",
    "process_attempts": 1,
    "processed_at": T0,
    "event_id": "new",
    "webhook_status": "scheduled",
    "next_attempt_at": T0,
}
RETRY: Mapping[str, Any] = {**SCHEDULED, "webhook_status": "retry", "webhook_attempts": 1}
DELIVERED: Mapping[str, Any] = {
    **SCHEDULED,
    "webhook_status": "delivered",
    "webhook_attempts": 1,
    "next_attempt_at": None,
    "delivered_at": T0 + SECOND,
}
DEAD_LETTER: Mapping[str, Any] = {
    **SCHEDULED,
    "webhook_status": "dead_letter",
    "webhook_attempts": 3,
    "next_attempt_at": None,
}


def payment_values(state: Mapping[str, Any], **changes: Any) -> dict[str, Any]:
    payment_id = uuid7()
    values: dict[str, Any] = {
        "id": payment_id,
        "idempotency_key": f"db06-{payment_id}",
        "request_hash": secrets.token_bytes(32),
        "amount": Decimal("10.00"),
        "currency": "RUB",
        "webhook_url": "https://example.com/hook",
        "simulate_decline": False,
        "created_at": T0,
        "updated_at": T0,
        **state,
        **changes,
    }
    if values["event_id"] == "new":
        values["event_id"] = uuid7()
    return values


def task_values(payment_id: UUID, **changes: Any) -> dict[str, Any]:
    """A ``payment.process`` row as T1 writes it: no lease, ``publish_after = available_at``."""
    task_id = uuid7()
    envelope = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(task_id),
        payment_id=str(payment_id),
        attempt=1,
    )
    return {
        "id": task_id,
        "payment_id": payment_id,
        "kind": TaskKind.PAYMENT_PROCESS.value,
        "attempt": 1,
        "payload": json.dumps(envelope.model_dump(mode="json")),
        "request_id": uuid7(),
        "created_at": T0,
        "available_at": T0,
        "lease_token": None,
        "lease_until": None,
        "publish_attempts": 0,
        "publish_after": T0,
        "published_at": None,
        "handled_at": None,
        **changes,
    }


async def insert(connection: asyncpg.Connection, table: str, values: Mapping[str, Any]) -> None:
    assert table in {"payments", "outbox"}
    columns = ", ".join(values)
    placeholders = ", ".join(f"${number}" for number in range(1, len(values) + 1))
    await connection.execute(
        f"INSERT INTO {table} ({columns}) VALUES ({placeholders})",  # noqa: S608 - fixed names
        *values.values(),
    )


async def new_task(connection: asyncpg.Connection, **changes: Any) -> UUID:
    payment = payment_values(PENDING)
    await insert(connection, "payments", payment)
    task = task_values(payment["id"], **changes)
    await insert(connection, "outbox", task)
    task_id: UUID = task["id"]
    return task_id


async def rejected(write: Awaitable[Any]) -> str | None:
    """The CHECK constraint that refused ``write``."""
    with pytest.raises(asyncpg.CheckViolationError) as error:
        await write
    constraint: str | None = error.value.constraint_name
    return constraint


# --- outbox: lease ------------------------------------------------------------------------


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(
    "lease",
    [{"lease_token": uuid7()}, {"lease_until": T0 + LEASE}],
    ids=["token_without_deadline", "deadline_without_token"],
)
async def test_half_a_lease_is_not_inserted(
    worker: asyncpg.Connection, lease: dict[str, Any]
) -> None:
    payment = payment_values(PENDING)
    await insert(worker, "payments", payment)
    write = insert(worker, "outbox", task_values(payment["id"], **lease))
    assert await rejected(write) == "ck_lease_pair"


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(
    "assignment",
    [
        "lease_token = NULL",
        "lease_until = NULL",
        "lease_until = NULL, lease_token = gen_random_uuid()",
    ],
    ids=["token_released_alone", "deadline_released_alone", "deadline_dropped_on_takeover"],
)
async def test_a_held_lease_is_not_left_half_released(
    worker: asyncpg.Connection, assignment: str
) -> None:
    task_id = await new_task(worker, lease_token=uuid7(), lease_until=T0 + LEASE)
    write = worker.execute(f"UPDATE outbox SET {assignment} WHERE id = $1", task_id)  # noqa: S608
    assert await rejected(write) == "ck_lease_pair"


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(
    "assignment",
    ["lease_token = gen_random_uuid()", "lease_until = now() + interval '30 seconds'"],
    ids=["token_alone", "deadline_alone"],
)
async def test_a_free_row_is_not_claimed_by_half(
    worker: asyncpg.Connection, assignment: str
) -> None:
    task_id = await new_task(worker)
    write = worker.execute(f"UPDATE outbox SET {assignment} WHERE id = $1", task_id)  # noqa: S608
    assert await rejected(write) == "ck_lease_pair"


@pytest.mark.case("DB-06")
async def test_a_whole_lease_is_taken_and_released(worker: asyncpg.Connection) -> None:
    """The Publisher's claim and release (spec §5.3 steps 2, 4, 5) pass the same rule."""
    task_id = await new_task(worker)
    claimed = await worker.fetchrow(
        """
        UPDATE outbox SET lease_token = gen_random_uuid(), lease_until = now() + $2,
            publish_attempts = publish_attempts + 1
        WHERE id = $1 RETURNING lease_token, lease_until, publish_attempts
        """,
        task_id,
        LEASE,
    )
    assert claimed["lease_token"] is not None
    assert claimed["lease_until"] is not None
    assert claimed["publish_attempts"] == 1
    released = await worker.fetchrow(
        """
        UPDATE outbox SET lease_token = NULL, lease_until = NULL, published_at = now()
        WHERE id = $1 AND lease_token = $2 RETURNING lease_token, lease_until
        """,
        task_id,
        claimed["lease_token"],
    )
    assert tuple(released) == (None, None)


# --- outbox: publication time --------------------------------------------------------------


@pytest.mark.case("DB-06")
async def test_publish_after_before_available_at_is_not_inserted(
    worker: asyncpg.Connection,
) -> None:
    payment = payment_values(PENDING)
    await insert(worker, "payments", payment)
    task = task_values(payment["id"], available_at=T0, publish_after=T0 - MICROSECOND)
    assert await rejected(insert(worker, "outbox", task)) == "ck_publish_after"


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(
    "assignment",
    [
        "publish_after = available_at - interval '1 microsecond'",
        "available_at = publish_after + interval '1 second'",
    ],
    ids=["backoff_moved_back", "row_postponed_past_its_backoff"],
)
async def test_publish_after_never_moves_before_available_at(
    worker: asyncpg.Connection, assignment: str
) -> None:
    task_id = await new_task(worker)
    write = worker.execute(f"UPDATE outbox SET {assignment} WHERE id = $1", task_id)  # noqa: S608
    assert await rejected(write) == "ck_publish_after"


@pytest.mark.case("DB-06")
async def test_publication_times_the_schema_accepts(worker: asyncpg.Connection) -> None:
    """Boundaries and the order §4.2 allows: equal thresholds, handled before published."""
    task_id = await new_task(worker, available_at=T0, publish_after=T0)
    backoff = await worker.fetchval(
        "UPDATE outbox SET publish_after = available_at + interval '2 seconds' "
        "WHERE id = $1 RETURNING publish_after - available_at",
        task_id,
    )
    assert backoff == timedelta(seconds=2)
    # The consumer may commit its result before the Publisher records the confirm.
    order = await worker.fetchrow(
        "UPDATE outbox SET handled_at = $2, published_at = $3 WHERE id = $1 "
        "RETURNING handled_at < published_at AS handled_first",
        task_id,
        T0 + SECOND,
        T0 + 2 * SECOND,
    )
    assert order["handled_first"] is True


# --- payments: outcome and delivery times --------------------------------------------------

_PAYMENT_CONTRADICTIONS = [
    pytest.param(PENDING, {"processed_at": T0}, "ck_final_fields", id="pending_with_outcome_time"),
    pytest.param(PENDING, {"event_id": "new"}, "ck_final_fields", id="pending_with_event_id"),
    pytest.param(SCHEDULED, {"processed_at": None}, "ck_final_fields", id="final_without_time"),
    pytest.param(SCHEDULED, {"event_id": None}, "ck_final_fields", id="final_without_event_id"),
    pytest.param(PENDING, {"next_attempt_at": T0}, "ck_next_attempt", id="not_ready_with_due"),
    pytest.param(SCHEDULED, {"next_attempt_at": None}, "ck_next_attempt", id="scheduled_no_due"),
    pytest.param(RETRY, {"next_attempt_at": None}, "ck_next_attempt", id="retry_without_due"),
    pytest.param(DELIVERED, {"next_attempt_at": T0}, "ck_next_attempt", id="delivered_with_due"),
    pytest.param(DEAD_LETTER, {"next_attempt_at": T0}, "ck_next_attempt", id="dead_with_due"),
    pytest.param(DELIVERED, {"delivered_at": None}, "ck_delivered_at", id="delivered_no_time"),
    pytest.param(RETRY, {"delivered_at": T0}, "ck_delivered_at", id="retry_with_delivery_time"),
    pytest.param(
        DEAD_LETTER, {"delivered_at": T0}, "ck_delivered_at", id="dead_with_delivery_time"
    ),
]


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(("state", "changes", "constraint"), _PAYMENT_CONTRADICTIONS)
async def test_contradictory_payment_times_are_not_inserted(
    worker: asyncpg.Connection,
    state: Mapping[str, Any],
    changes: dict[str, Any],
    constraint: str,
) -> None:
    write = insert(worker, "payments", payment_values(state, **changes))
    assert await rejected(write) == constraint


@pytest.mark.case("DB-06")
@pytest.mark.parametrize("state", [PENDING, SCHEDULED, RETRY, DELIVERED, DEAD_LETTER])
async def test_consistent_payment_times_are_accepted(
    worker: asyncpg.Connection, state: Mapping[str, Any]
) -> None:
    """The baselines above are valid, so each rejection comes from the one changed field."""
    await insert(worker, "payments", payment_values(state))


@pytest.mark.case("DB-06")
@pytest.mark.parametrize(
    ("assignment", "constraint"),
    [
        (
            "webhook_status = 'delivered', webhook_attempts = 1, delivered_at = now()",
            "ck_next_attempt",
        ),
        (
            "webhook_status = 'delivered', webhook_attempts = 1, next_attempt_at = NULL",
            "ck_delivered_at",
        ),
        (
            "webhook_status = 'retry', webhook_attempts = 1, next_attempt_at = NULL",
            "ck_next_attempt",
        ),
    ],
    ids=["delivered_keeps_its_due_time", "delivered_without_time", "retry_without_due_time"],
)
async def test_a_delivery_transition_must_move_every_time_field(
    worker: asyncpg.Connection, assignment: str, constraint: str
) -> None:
    """T3 (spec §4.3): a 2xx clears the schedule and sets ``delivered_at`` in one UPDATE."""
    payment = payment_values(SCHEDULED)
    await insert(worker, "payments", payment)
    write = worker.execute(
        f"UPDATE payments SET {assignment} WHERE id = $1",  # noqa: S608
        payment["id"],
    )
    assert await rejected(write) == constraint
    delivered = await worker.fetchrow(
        """
        UPDATE payments SET webhook_status = 'delivered', webhook_attempts = 1,
            next_attempt_at = NULL, delivered_at = now()
        WHERE id = $1 RETURNING webhook_status, next_attempt_at
        """,
        payment["id"],
    )
    assert tuple(delivered) == ("delivered", None)
