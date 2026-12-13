"""``payments.tools.diag`` without infrastructure: thresholds, row states, rendering, CLI.

The SQL itself runs against a real PostgreSQL in ``tests/integration/test_diag.py``; here the
database and the broker are fakes behind the tool's own interfaces.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import socket
import subprocess
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4, uuid7

import pytest
from aio_pika.exceptions import AMQPConnectionError, ChannelNotFoundEntity
from hypothesis import given
from hypothesis import strategies as st
from pydantic import SecretStr, ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from payments.adapters import rabbit
from payments.observability import ALLOWED_FIELDS, JsonFormatter, get_logger
from payments.settings import (
    DIAG_DB_PASSWORD_SECRETS,
    DIAG_ROLE_SECRETS,
    ConfigError,
    DiagSettings,
)
from payments.tools import diag
from payments.tools.diag import (
    Backlog,
    BrokerReport,
    Check,
    Connections,
    DbSummary,
    Delivery,
    OutboxRow,
    PaymentInfo,
    PaymentReport,
    QueueStats,
    RowState,
    StuckRow,
    UnpublishableRow,
    Verdict,
)

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
PASSWORD = "0123456789abcdef" * 4


def ago(seconds: float) -> datetime:
    return NOW - timedelta(seconds=seconds)


def make_summary(**overrides: Any) -> DbSummary:
    base = DbSummary(
        now=NOW,
        payments=diag.count_payments(
            [
                ("pending", None, "not_ready", 2),
                ("succeeded", None, "delivered", 7),
                ("failed", "declined", "delivered", 1),
            ]
        ),
        outbox=diag.count_outbox([("payment.process", 1, 10), ("webhook.send", 1, 8)]),
        backlog=Backlog(depth=2, due=1, backing_off=0, leased=0, oldest_due_at=ago(1.5)),
        stuck_count=0,
        oldest_stuck_at=None,
        stuck_rows=(),
        old_rows=0,
        delivery=Delivery(3600, 8, 2.5, 4.75),
        connections=Connections(4, 1),
    )
    return replace(base, **overrides)


def stuck_row(age: float) -> StuckRow:
    return StuckRow(uuid7(), uuid7(), "webhook.send", 2, uuid4(), ago(age))


def unpublishable_row(error: str, age: float) -> UnpublishableRow:
    return UnpublishableRow(uuid7(), uuid7(), "payment.process", 1, uuid4(), error, 9, ago(age))


HEALTHY_BROKER = BrokerReport(
    "ok",
    {rabbit.QUEUE_WORK: QueueStats(0, 1), rabbit.QUEUE_DLQ: QueueStats(0, 0)},
)


def make_row(**overrides: Any) -> OutboxRow:
    base = OutboxRow(
        message_id=uuid7(),
        kind="payment.process",
        attempt=1,
        request_id=uuid4(),
        created_at=ago(30),
        available_at=ago(30),
        publish_after=ago(30),
        publish_attempts=0,
        last_publish_error=None,
        published_at=None,
        handled_at=None,
        lease_until=None,
        reason=None,
        source_message_id=None,
    )
    return replace(base, **overrides)


def make_report(*rows: OutboxRow) -> PaymentReport:
    info = PaymentInfo(
        payment_id=uuid7(),
        status="failed",
        failure_code="processing_exhausted",
        process_attempts=3,
        created_at=ago(100),
        updated_at=ago(50),
        processed_at=ago(60),
        event_id=uuid7(),
        webhook_status="retry",
        webhook_attempts=1,
        next_attempt_at=NOW + timedelta(seconds=4),
        delivered_at=None,
        last_webhook_error="http_5xx",
    )
    return PaymentReport(NOW, info, rows)


# --- small pieces --------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["pending", "payment.dead", "http_5xx", "a" * 64, "x:y-z"])
def test_safe_token_keeps_codes(value: str) -> None:
    assert diag.safe_token(value) == value


@pytest.mark.parametrize(
    "value", ["", "a" * 65, "https://x.example/?t=1", "two words", "ж", None, 5, b"pending"]
)
def test_safe_token_rejects_anything_else(value: object) -> None:
    assert diag.safe_token(value) == diag.INVALID


@given(st.text())
def test_safe_token_output_is_always_safe(value: str) -> None:
    result = diag.safe_token(value)
    assert result in {value, diag.INVALID}
    assert " " not in result
    assert "/" not in result


def test_age_seconds() -> None:
    assert diag.age_seconds(NOW, None) is None
    assert diag.age_seconds(NOW, ago(12.5)) == 12.5
    # the client clock is not involved; a future time (clock skew between rows) is 0, not < 0
    assert diag.age_seconds(NOW, NOW + timedelta(seconds=3)) == 0.0


def test_optional_uuid() -> None:
    value = uuid7()
    assert diag.optional_uuid(str(value)) == value
    assert diag.optional_uuid(None) is None
    assert diag.optional_uuid("https://x.example/hook") is None


def test_count_payments_shows_every_known_value() -> None:
    counts = diag.count_payments([])
    assert counts.total == 0
    assert counts.by_status == {"pending": 0, "succeeded": 0, "failed": 0}
    assert counts.by_failure_code == {"declined": 0, "processing_exhausted": 0}
    assert list(counts.by_webhook_status) == [
        "not_ready",
        "scheduled",
        "retry",
        "delivered",
        "dead_letter",
    ]


def test_count_payments_folds_groups() -> None:
    counts = diag.count_payments(
        [
            ("succeeded", None, "delivered", 5),
            ("failed", "declined", "delivered", 2),
            ("failed", "declined", "dead_letter", 1),
            ("failed", "processing_exhausted", "retry", 1),
        ]
    )
    assert counts.total == 9
    assert counts.by_status == {"pending": 0, "succeeded": 5, "failed": 4}
    assert counts.by_failure_code == {"declined": 3, "processing_exhausted": 1}
    assert counts.by_webhook_status["delivered"] == 7


def test_unexpected_values_are_counted_but_not_echoed() -> None:
    counts = diag.count_payments([("weird value!", "<script>", "x" * 100, 1)])
    assert counts.by_status[diag.INVALID] == 1
    assert counts.by_failure_code[diag.INVALID] == 1
    assert counts.by_webhook_status[diag.INVALID] == 1


_GROUP = st.tuples(
    st.sampled_from(["pending", "succeeded", "failed"]),
    st.sampled_from([None, "declined", "processing_exhausted"]),
    st.sampled_from(["not_ready", "scheduled", "retry", "delivered", "dead_letter"]),
    st.integers(min_value=0, max_value=10**6),
)


@given(st.lists(_GROUP, max_size=20))
def test_count_payments_totals_agree(groups: list[tuple[str, str | None, str, int]]) -> None:
    counts = diag.count_payments(groups)
    assert counts.total == sum(group[3] for group in groups)
    assert sum(counts.by_status.values()) == counts.total
    assert sum(counts.by_webhook_status.values()) == counts.total
    assert sum(counts.by_failure_code.values()) == sum(g[3] for g in groups if g[1] is not None)


def test_count_outbox_retries_and_dead_rows() -> None:
    counts = diag.count_outbox(
        [
            ("payment.process", 1, 10),
            ("payment.process", 2, 3),
            ("payment.process", 3, 1),
            ("webhook.send", 1, 9),
            ("webhook.send", 3, 2),
            ("payment.dead", 3, 1),
            ("webhook.dead", 3, 2),
        ]
    )
    assert counts.total == 28
    assert counts.by_kind == {
        "payment.process": 14,
        "webhook.send": 11,
        "payment.dead": 1,
        "webhook.dead": 2,
    }
    # dead rows always have attempt 3 but are not retries
    assert counts.retries == {"payment.process": 4, "webhook.send": 2}
    assert counts.dead_rows == 3


def test_count_outbox_empty() -> None:
    counts = diag.count_outbox([])
    assert (counts.total, counts.dead_rows) == (0, 0)
    assert counts.retries == {"payment.process": 0, "webhook.send": 0}


# --- row states ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("overrides", "state"),
    [
        ({"handled_at": ago(1), "published_at": None}, RowState.HANDLED),  # consumer first
        ({"published_at": ago(3600), "handled_at": ago(1)}, RowState.HANDLED),
        ({"published_at": ago(5)}, RowState.PUBLISHED),
        ({"published_at": ago(diag.STUCK_AFTER_SECONDS)}, RowState.PUBLISHED),
        ({"published_at": ago(diag.STUCK_AFTER_SECONDS + 0.001)}, RowState.STUCK),
        (
            {"kind": "payment.dead", "attempt": 3, "published_at": ago(86400)},
            RowState.DEAD_LETTERED,
        ),
        ({"kind": "webhook.dead", "attempt": 3, "published_at": ago(1)}, RowState.DEAD_LETTERED),
        ({"available_at": NOW + timedelta(seconds=2)}, RowState.SCHEDULED),
        ({"available_at": NOW}, RowState.DUE),
        ({"available_at": ago(diag.PUBLISH_LAG_LIMIT_SECONDS)}, RowState.DUE),
        ({"available_at": ago(diag.PUBLISH_LAG_LIMIT_SECONDS + 0.001)}, RowState.OVERDUE),
        ({"lease_until": NOW + timedelta(seconds=10)}, RowState.LEASED),
        ({"lease_until": ago(1)}, RowState.DUE),  # an expired lease is free
        ({"publish_after": NOW + timedelta(seconds=4)}, RowState.BACKOFF),
        # a dead row the DLQ route refused stays in the backlog like any other (§6.4)
        ({"kind": "payment.dead", "attempt": 3, "available_at": ago(120)}, RowState.OVERDUE),
        # overdue wins over leased and backoff: the row has waited that long anyway
        ({"available_at": ago(90), "lease_until": NOW + timedelta(seconds=9)}, RowState.OVERDUE),
        ({"available_at": ago(90), "publish_after": NOW + timedelta(seconds=9)}, RowState.OVERDUE),
        # refused as stored: fails on every claim, whatever its age, lease or backoff
        (
            {"last_publish_error": "invalid_task", "publish_after": NOW + timedelta(seconds=60)},
            RowState.UNPUBLISHABLE,
        ),
        (
            {"last_publish_error": "unroutable_kind", "available_at": ago(90)},
            RowState.UNPUBLISHABLE,
        ),
        (
            {"last_publish_error": "invalid_task", "lease_until": NOW + timedelta(seconds=9)},
            RowState.UNPUBLISHABLE,
        ),
        (
            {"kind": "webhook.dead", "attempt": 3, "last_publish_error": "invalid_task"},
            RowState.UNPUBLISHABLE,
        ),
        # a transport failure heals by itself: the row is only backing off
        (
            {"last_publish_error": "publish_nack", "publish_after": NOW + timedelta(seconds=4)},
            RowState.BACKOFF,
        ),
        ({"last_publish_error": "broker_unavailable"}, RowState.DUE),
        # handled or published (a repaired row) is no longer refused
        ({"last_publish_error": "invalid_task", "handled_at": ago(1)}, RowState.HANDLED),
        ({"last_publish_error": "invalid_task", "published_at": ago(1)}, RowState.PUBLISHED),
    ],
)
def test_row_state(overrides: dict[str, Any], state: RowState) -> None:
    assert diag.row_state(make_row(**overrides), NOW) is state


def test_payment_exit_code() -> None:
    assert diag.payment_exit_code(make_report()) == 0
    assert diag.payment_exit_code(make_report(make_row(handled_at=ago(1)))) == 0
    assert diag.payment_exit_code(make_report(make_row(published_at=ago(601)))) == 1
    assert diag.payment_exit_code(make_report(make_row(available_at=ago(61)))) == 1
    # found corrupt a second ago: attention at once, not only after the lag limit
    refused = make_row(available_at=ago(1), last_publish_error="invalid_task")
    assert diag.payment_exit_code(make_report(refused)) == 1


def test_payments_exit_code() -> None:
    assert diag.payments_exit_code(()) == diag.EXIT_NOT_FOUND
    healthy, stuck = make_report(), make_report(make_row(published_at=ago(601)))
    assert diag.payments_exit_code((healthy,)) == diag.EXIT_OK
    assert diag.payments_exit_code((healthy, stuck)) == diag.EXIT_ATTENTION


def _waiting(status: str, webhook: str, age: float, *rows: OutboxRow) -> PaymentReport:
    report = make_report(*rows)
    info = replace(report.payment, status=status, webhook_status=webhook, updated_at=ago(age))
    return replace(report, payment=info)


@pytest.mark.parametrize(
    ("status", "webhook", "age", "rows", "missing"),
    [
        ("pending", "not_ready", 301, (), ("payment.process",)),
        ("pending", "not_ready", 300, (), ()),  # not older than the limit yet
        ("pending", "not_ready", 3600, ({"handled_at": ago(1)},), ("payment.process",)),
        ("pending", "not_ready", 3600, ({},), ()),
        ("pending", "not_ready", 3600, ({"kind": "webhook.send"},), ("payment.process",)),
        ("succeeded", "scheduled", 900, (), ("webhook.send",)),
        ("failed", "retry", 900, ({"kind": "webhook.send", "published_at": ago(1)},), ()),
        ("failed", "retry", 900, ({"kind": "payment.process"},), ("webhook.send",)),
        ("succeeded", "delivered", 3600, (), ()),
        ("failed", "dead_letter", 3600, (), ()),
    ],
)
def test_missing_tasks(
    status: str,
    webhook: str,
    age: float,
    rows: tuple[dict[str, Any], ...],
    missing: tuple[str, ...],
) -> None:
    report = _waiting(status, webhook, age, *(make_row(**row) for row in rows))
    assert diag.missing_tasks(report) == missing
    assert diag.payment_exit_code(report) == (1 if missing else 0)


# --- checks --------------------------------------------------------------------------------


def _verdicts(checks: Sequence[Check]) -> dict[str, Verdict]:
    return {check.name: check.verdict for check in checks}


def test_healthy_summary_passes_every_check() -> None:
    checks = diag.evaluate(make_summary(), HEALTHY_BROKER)
    assert _verdicts(checks) == dict.fromkeys(
        (
            "stuck_rows",
            "unpublishable_rows",
            "publish_lag_seconds",
            "orphaned_payments",
            "dlq_depth",
            "consumers",
        ),
        Verdict.OK,
    )
    assert diag.exit_code(checks) == 0


@pytest.mark.parametrize(("count", "verdict"), [(0, Verdict.OK), (1, Verdict.FAIL)])
def test_stuck_rows_boundary(count: int, verdict: Verdict) -> None:
    checks = diag.evaluate(make_summary(stuck_count=count), HEALTHY_BROKER)
    assert _verdicts(checks)["stuck_rows"] is verdict


@pytest.mark.parametrize(("count", "verdict"), [(0, Verdict.OK), (1, Verdict.FAIL)])
def test_unpublishable_rows_boundary(count: int, verdict: Verdict) -> None:
    checks = diag.evaluate(make_summary(unpublishable_count=count), BrokerReport("skipped"))
    assert _verdicts(checks)["unpublishable_rows"] is verdict
    # kept apart from the stuck rows of §7.3 (published, not handled)
    assert _verdicts(checks)["stuck_rows"] is Verdict.OK
    assert diag.exit_code(checks) == (0 if verdict is Verdict.OK else 1)


@pytest.mark.parametrize(
    ("lag", "verdict"),
    [
        (None, Verdict.OK),  # nothing due
        (0.0, Verdict.OK),
        (60.0, Verdict.OK),
        (60.001, Verdict.FAIL),
        (3600.0, Verdict.FAIL),
    ],
)
def test_publish_lag_boundary(lag: float | None, verdict: Verdict) -> None:
    oldest = None if lag is None else ago(lag)
    summary = make_summary(backlog=Backlog(1, 1, 0, 0, oldest))
    assert _verdicts(diag.evaluate(summary, HEALTHY_BROKER))["publish_lag_seconds"] is verdict


@pytest.mark.parametrize(
    ("dlq", "work", "expected"),
    [
        (QueueStats(0, 0), QueueStats(5, 1), {"dlq_depth": Verdict.OK, "consumers": Verdict.OK}),
        (QueueStats(1, 0), QueueStats(0, 1), {"dlq_depth": Verdict.FAIL, "consumers": Verdict.OK}),
        (QueueStats(0, 0), QueueStats(0, 0), {"dlq_depth": Verdict.OK, "consumers": Verdict.FAIL}),
        (None, QueueStats(0, 1), {"dlq_depth": Verdict.FAIL, "consumers": Verdict.OK}),
        (QueueStats(0, 0), None, {"dlq_depth": Verdict.OK, "consumers": Verdict.FAIL}),
    ],
)
def test_broker_checks(
    dlq: QueueStats | None, work: QueueStats | None, expected: dict[str, Verdict]
) -> None:
    broker = BrokerReport("ok", {rabbit.QUEUE_WORK: work, rabbit.QUEUE_DLQ: dlq})
    verdicts = _verdicts(diag.evaluate(make_summary(), broker))
    assert {name: verdicts[name] for name in expected} == expected


def test_broker_checks_are_unknown_when_unreachable_and_absent_when_skipped() -> None:
    unreachable = diag.evaluate(make_summary(), BrokerReport("unavailable", error="OSError"))
    assert _verdicts(unreachable)["dlq_depth"] is Verdict.UNKNOWN
    assert _verdicts(unreachable)["consumers"] is Verdict.UNKNOWN
    assert diag.exit_code(unreachable) == diag.EXIT_UNAVAILABLE
    skipped = diag.evaluate(make_summary(), BrokerReport("skipped"))
    assert set(_verdicts(skipped)) == {
        "stuck_rows",
        "unpublishable_rows",
        "publish_lag_seconds",
        "orphaned_payments",
    }


@pytest.mark.parametrize(
    ("orphaned", "verdict"),
    [
        ({"payment.process": 0, "webhook.send": 0}, Verdict.OK),
        ({"payment.process": 1, "webhook.send": 0}, Verdict.FAIL),
        ({"payment.process": 0, "webhook.send": 2}, Verdict.FAIL),
    ],
)
def test_orphaned_payments_check(orphaned: dict[str, int], verdict: Verdict) -> None:
    checks = diag.evaluate(make_summary(orphaned=orphaned), BrokerReport("skipped"))
    assert _verdicts(checks)["orphaned_payments"] is verdict
    assert diag.exit_code(checks) == (0 if verdict is Verdict.OK else 1)


def _check(verdict: Verdict) -> Check:
    return Check("x", 1, 0, "max", verdict)


@given(st.lists(st.sampled_from(list(Verdict)), max_size=6))
def test_exit_code_precedence(verdicts: list[Verdict]) -> None:
    code = diag.exit_code([_check(verdict) for verdict in verdicts])
    if Verdict.FAIL in verdicts:
        assert code == diag.EXIT_ATTENTION
    elif Verdict.UNKNOWN in verdicts:
        assert code == diag.EXIT_UNAVAILABLE
    else:
        assert code == diag.EXIT_OK


# --- rendering -----------------------------------------------------------------------------


def _attention() -> tuple[DbSummary, BrokerReport, tuple[Check, ...]]:
    rows = (stuck_row(900), stuck_row(700))
    summary = make_summary(
        stuck_count=5,
        oldest_stuck_at=rows[0].published_at,
        stuck_rows=rows,
        old_rows=12,
        orphaned={"payment.process": 1, "webhook.send": 2},
        unpublishable_count=3,
        unpublishable_rows=(
            unpublishable_row("invalid_task", 3600),
            unpublishable_row("unroutable_kind", 120),
        ),
    )
    broker = BrokerReport(
        "ok", {rabbit.QUEUE_WORK: QueueStats(3, 1), rabbit.QUEUE_DLQ: QueueStats(2, 0)}
    )
    return summary, broker, diag.evaluate(summary, broker)


def test_summary_table() -> None:
    summary, broker, checks = _attention()
    table = diag.summary_table(summary, broker, checks)
    assert table.startswith("diag summary at 2026-12-13T12:00:00.000000Z")
    assert "status            pending 2 · succeeded 7 · failed 1" in table
    assert "failure_code      declined 1 · processing_exhausted 0" in table
    assert "lag 1.5 s" in table
    assert "stuck > 10 min    5 · oldest 900 s" in table
    assert "older than 30 d   12" in table
    assert "orphaned payments   3 · no open task of payment.process 1 · webhook.send 2" in table
    assert "  FAIL  orphaned_payments             3  <= 0" in table
    assert "delivery (60 min)  count 8 · p50 2500 ms · p95 4750 ms" in table
    assert "payments.dlq 2 msg / 0 consumers" in table
    assert "  FAIL  stuck_rows                    5  <= 0" in table
    assert "  FAIL  dlq_depth                     2  <= 0" in table
    assert "  ok    consumers                     1  >= 1" in table
    assert "stuck rows (oldest first, 2 shown)" in table
    for row in summary.stuck_rows:
        assert str(row.message_id) in table
        assert str(row.payment_id) in table
    assert "  unpublishable     3\n" in table
    assert "  FAIL  unpublishable_rows            3  <= 0" in table
    assert "unpublishable rows (oldest first, 2 shown)" in table
    first, second = summary.unpublishable_rows
    assert (
        f"  {first.message_id}  payment {first.payment_id}  payment.process #1  "
        "last error invalid_task  publish attempts 9"
    ) in table
    assert f"{second.message_id}  payment {second.payment_id}" in table
    assert "last error unroutable_kind" in table


def test_summary_table_without_problems() -> None:
    summary = make_summary(delivery=Delivery(600, 0, None, None))
    table = diag.summary_table(
        summary, BrokerReport("skipped"), diag.evaluate(summary, BrokerReport("skipped"))
    )
    assert "stuck rows" not in table
    assert "stuck > 10 min    0\n" in table
    assert "  unpublishable     0\n" in table
    assert "unpublishable rows" not in table
    assert "orphaned payments   0 · no open task of payment.process 0 · webhook.send 0" in table
    assert "delivery (10 min)  count 0 · p50 - ms · p95 - ms" in table
    assert "broker              skipped (--no-broker)" in table


def test_broker_lines() -> None:
    unavailable = diag.summary_table(
        make_summary(), BrokerReport("unavailable", error="ConnectionRefusedError"), ()
    )
    assert "broker              unavailable (ConnectionRefusedError)" in unavailable
    missing = diag.summary_table(make_summary(), BrokerReport("ok", {rabbit.QUEUE_DLQ: None}), ())
    assert "payments.dlq not declared" in missing
    unknown = diag.summary_table(
        make_summary(),
        BrokerReport("unavailable"),
        diag.evaluate(make_summary(), BrokerReport("unavailable")),
    )
    assert "  ??    dlq_depth                     -  <= 0" in unknown


def test_summary_json() -> None:
    summary, broker, checks = _attention()
    document = json.loads(diag.summary_json(summary, broker, checks))
    assert document["generated_at"] == "2026-12-13T12:00:00.000000Z"
    assert document["exit_code"] == 1
    assert document["payments"]["by_status"] == {"pending": 2, "succeeded": 7, "failed": 1}
    assert document["outbox"]["backlog"] == {
        "depth": 2,
        "due": 1,
        "backing_off": 0,
        "leased": 0,
        "oldest_due_at": "2026-12-13T11:59:58.500000Z",
        "lag_seconds": 1.5,
    }
    assert document["outbox"]["stuck"] == 5
    assert document["outbox"]["oldest_stuck_age_seconds"] == 900
    assert document["delivery"] == {
        "window_seconds": 3600,
        "count": 8,
        "p50_ms": 2500.0,
        "p95_ms": 4750.0,
    }
    assert document["dlq_depth"] == 2
    assert document["broker"]["queues"][rabbit.QUEUE_DLQ] == {"messages": 2, "consumers": 0}
    assert {c["name"]: c["verdict"] for c in document["checks"]} == {
        "stuck_rows": "fail",
        "unpublishable_rows": "fail",
        "publish_lag_seconds": "ok",
        "orphaned_payments": "fail",
        "dlq_depth": "fail",
        "consumers": "ok",
    }
    assert [row["age_seconds"] for row in document["stuck_rows"]] == [900, 700]
    assert document["outbox"]["unpublishable"] == 3
    first = summary.unpublishable_rows[0]
    assert document["unpublishable_rows"][0] == {
        "message_id": str(first.message_id),
        "payment_id": str(first.payment_id),
        "kind": "payment.process",
        "attempt": 1,
        "request_id": str(first.request_id),
        "last_publish_error": "invalid_task",
        "publish_attempts": 9,
        "available_at": "2026-12-13T11:00:00.000000Z",
    }
    assert [row["last_publish_error"] for row in document["unpublishable_rows"]] == [
        "invalid_task",
        "unroutable_kind",
    ]
    assert document["orphaned"] == {"payment.process": 1, "webhook.send": 2}


def test_summary_json_without_broker() -> None:
    summary = make_summary(delivery=Delivery(60, 0, None, None))
    document = json.loads(diag.summary_json(summary, BrokerReport("skipped"), ()))
    assert document["dlq_depth"] is None
    assert document["broker"] == {"state": "skipped", "error": None, "queues": {}}
    assert document["delivery"]["p50_ms"] is None
    assert document["outbox"]["oldest_stuck_age_seconds"] is None
    assert document["outbox"]["unpublishable"] == 0
    assert document["unpublishable_rows"] == []


def _chain() -> PaymentReport:
    process = make_row(attempt=3, published_at=ago(80), handled_at=ago(79))
    return make_report(
        process,
        make_row(
            kind="payment.dead",
            attempt=3,
            published_at=ago(70),
            reason="processing_exhausted",
            source_message_id=process.message_id,
        ),
        make_row(
            kind="webhook.send",
            attempt=2,
            available_at=ago(120),
            publish_after=NOW + timedelta(seconds=30),
            publish_attempts=4,
            last_publish_error="broker_unavailable",
        ),
    )


def test_payment_table() -> None:
    report = _chain()
    table = diag.payment_table(report)
    assert f"payment {report.payment.payment_id} at 2026-12-13T12:00:00.000000Z" in table
    assert "status            failed (processing_exhausted) · process attempts 3" in table
    assert "last error http_5xx" in table
    assert "outbox chain (3 rows)" in table
    assert "payment.dead #3  dead_lettered" in table
    assert "reason processing_exhausted" in table
    assert f"source {report.rows[0].message_id}" in table
    assert "webhook.send #2  overdue" in table
    assert "last error broker_unavailable" in table


def test_payment_table_of_a_fresh_payment() -> None:
    report = replace(
        make_report(make_row()),
        payment=replace(
            make_report().payment,
            status="pending",
            failure_code=None,
            processed_at=None,
            event_id=None,
            webhook_status="not_ready",
            last_webhook_error=None,
        ),
    )
    table = diag.payment_table(report)
    assert "status            pending · process attempts 3" in table
    assert "processed         - · event -" in table
    assert "last error" not in table


def test_payment_table_of_an_orphaned_payment() -> None:
    report = _waiting("pending", "not_ready", 900)
    assert "  ORPHANED          no open payment.process row" in diag.payment_table(report)
    assert "ORPHANED" not in diag.payment_table(make_report())


def test_payments_table_lists_every_match() -> None:
    reports = (make_report(), _chain())
    table = diag.payments_table(reports)
    assert table.startswith("the ID matches 2 payments\n\n")
    for report in reports:
        assert f"payment {report.payment.payment_id} at" in table
    assert diag.payments_table(reports[:1]) == diag.payment_table(reports[0])


def test_payments_table_says_when_the_list_was_cut() -> None:
    reports = (make_report(), _chain())
    table = diag.payments_table(reports, truncated=True)
    assert table.startswith("the ID matches more than 2 payments: only the first 2 shown\n\n")


def test_payment_json() -> None:
    report = _chain()
    document = json.loads(diag.payments_json((report,)))
    assert document["exit_code"] == 1
    assert document["matches"] == 1
    (match,) = document["payments"]
    assert match["missing_tasks"] == []
    payment = match["payment"]
    assert payment["payment_id"] == str(report.payment.payment_id)
    assert payment["webhook"] == {
        "status": "retry",
        "attempts": 1,
        "next_attempt_at": "2026-12-13T12:00:04.000000Z",
        "delivered_at": None,
        "last_error": "http_5xx",
    }
    outbox = match["outbox"]
    assert [row["state"] for row in outbox] == ["handled", "dead_lettered", "overdue"]
    assert outbox[1]["source_message_id"] == str(report.rows[0].message_id)
    assert outbox[2]["source_message_id"] is None
    # nothing a client sent besides the UUIDs
    assert set(payment) == {
        "payment_id",
        "status",
        "failure_code",
        "process_attempts",
        "created_at",
        "updated_at",
        "processed_at",
        "event_id",
        "webhook",
    }


def test_payments_json_of_several_matches() -> None:
    orphaned = _waiting("succeeded", "scheduled", 900)
    document = json.loads(diag.payments_json((make_report(), orphaned)))
    assert (document["exit_code"], document["matches"]) == (1, 2)
    assert document["truncated"] is False
    assert [match["missing_tasks"] for match in document["payments"]] == [[], ["webhook.send"]]
    cut = json.loads(diag.payments_json((make_report(),), truncated=True))
    assert (cut["matches"], cut["truncated"]) == (1, True)


# --- log records ---------------------------------------------------------------------------


@pytest.fixture
def records() -> Iterator[io.StringIO]:
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("diag"))
    logger = logging.getLogger("payments.diag.test")
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    yield buffer
    logger.removeHandler(handler)


def _lines(buffer: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines()]


_BASE_KEYS = {"ts", "level", "service", "logger", "action"}


def _assert_safe(lines: list[dict[str, Any]]) -> None:
    for line in lines:
        assert set(line) - _BASE_KEYS <= ALLOWED_FIELDS
        assert diag.INVALID not in json.dumps(line)


def test_log_summary(records: io.StringIO) -> None:
    summary, broker, checks = _attention()
    diag.log_summary(get_logger("payments.diag.test"), summary, broker, checks)
    lines = _lines(records)
    _assert_safe(lines)
    by_action: dict[str, list[dict[str, Any]]] = {}
    for line in lines:
        by_action.setdefault(line["action"], []).append(line)
    final = by_action["diag.summary"][0]
    assert final == final | {
        "level": "WARNING",
        "state": "attention",
        "exit_code": 1,
        "stuck": 5,
        "dlq_depth": 2,
        "old_rows": 12,
        "lag_seconds": 1.5,
    }
    assert by_action["diag.payments"][0]["by_status"] == {"pending": 2, "succeeded": 7, "failed": 1}
    assert len(by_action["diag.outbox.stuck"]) == 2
    refused = by_action["diag.outbox.unpublishable"]
    first = summary.unpublishable_rows[0]
    assert refused[0] == refused[0] | {
        "level": "WARNING",
        "message_id": str(first.message_id),
        "payment_id": str(first.payment_id),
        "request_id": str(first.request_id),
        "kind": "payment.process",
        "attempt": 1,
        "error_code": "invalid_task",
        "publish_attempts": 9,
    }
    assert [line["error_code"] for line in refused] == ["invalid_task", "unroutable_kind"]
    assert {line["reason"] for line in by_action["diag.check"]} == {
        "stuck_rows",
        "unpublishable_rows",
        "orphaned_payments",
        "dlq_depth",
    }
    orphaned = by_action["diag.payments.orphaned"][0]
    assert (orphaned["level"], orphaned["count"]) == ("WARNING", 3)
    # keyed by the kind of the missing task, so named after it
    assert orphaned["by_kind"] == {"payment.process": 1, "webhook.send": 2}
    assert "by_status" not in orphaned
    assert by_action["diag.outbox.kind"][0]["by_kind"]["payment.process"] >= 0
    assert set(by_action["diag.outbox.retries"][0]["by_kind"]) == {
        "payment.process",
        "webhook.send",
    }
    assert (
        by_action["diag.delivery"][0] | {"p50_ms": 2500.0, "p95_ms": 4750.0}
        == by_action["diag.delivery"][0]
    )
    assert {line["component"] for line in by_action["diag.broker.queue"]} == set(diag.QUEUES)


def test_log_summary_healthy_and_without_broker(records: io.StringIO) -> None:
    summary = make_summary(delivery=Delivery(60, 0, None, None), connections=Connections(1, 0))
    broker = BrokerReport("skipped")
    diag.log_summary(
        get_logger("payments.diag.test"), summary, broker, diag.evaluate(summary, broker)
    )
    lines = _lines(records)
    _assert_safe(lines)
    final = lines[-1]
    assert (final["action"], final["level"], final["state"]) == ("diag.summary", "INFO", "ok")
    assert "dlq_depth" not in final
    delivery = next(line for line in lines if line["action"] == "diag.delivery")
    assert "p50_ms" not in delivery  # absent, not null or [invalid]
    listen = next(line for line in lines if line["action"] == "diag.connections.listen")
    assert listen["state"] == "no_listener"
    assert next(line for line in lines if line["action"] == "diag.broker")["state"] == "skipped"
    orphaned = next(line for line in lines if line["action"] == "diag.payments.orphaned")
    assert (orphaned["level"], orphaned["count"]) == ("INFO", 0)


def test_log_summary_missing_queue_and_unreachable_broker(records: io.StringIO) -> None:
    log = get_logger("payments.diag.test")
    missing = BrokerReport("ok", {rabbit.QUEUE_DLQ: None, rabbit.QUEUE_WORK: QueueStats(0, 1)})
    diag.log_summary(log, make_summary(), missing, diag.evaluate(make_summary(), missing))
    down = BrokerReport("unavailable", error="ProbableAuthenticationError")
    diag.log_summary(log, make_summary(), down, diag.evaluate(make_summary(), down))
    lines = _lines(records)
    _assert_safe(lines)
    assert any(
        line["action"] == "diag.broker.queue" and line["state"] == "missing" for line in lines
    )
    assert any(line.get("error_code") == "ProbableAuthenticationError" for line in lines)
    assert lines[-1]["state"] == "incomplete"


def test_log_payment(records: io.StringIO) -> None:
    report = _chain()
    diag.log_payments(get_logger("payments.diag.test"), (report,))
    lines = _lines(records)
    _assert_safe(lines)
    assert lines[0]["action"] == "diag.payment"
    assert lines[0]["payment_id"] == str(report.payment.payment_id)
    rows = [line for line in lines if line["action"] == "diag.outbox.row"]
    assert [(row["state"], row["level"]) for row in rows] == [
        ("handled", "INFO"),
        ("dead_lettered", "INFO"),
        ("overdue", "WARNING"),
    ]
    assert rows[1]["reason"] == "processing_exhausted"
    assert rows[2]["error_code"] == "broker_unavailable"
    assert lines[-1] == lines[-1] | {"action": "diag.summary", "exit_code": 1, "count": 1}
    assert lines[-1]["level"] == "WARNING"


def test_log_payment_without_event(records: io.StringIO) -> None:
    report = make_report(make_row())
    report = replace(report, payment=replace(report.payment, event_id=None, failure_code=None))
    diag.log_payments(get_logger("payments.diag.test"), (report,))
    lines = _lines(records)
    _assert_safe(lines)
    assert "event_id" not in lines[0]
    assert lines[-1]["level"] == "INFO"


def test_log_payments_of_an_orphaned_payment(records: io.StringIO) -> None:
    report = _waiting("pending", "scheduled", 900)
    diag.log_payments(get_logger("payments.diag.test"), (report, make_report()))
    lines = _lines(records)
    _assert_safe(lines)
    orphaned = [line for line in lines if line["action"] == "diag.payment.orphaned"]
    assert [(line["kind"], line["level"]) for line in orphaned] == [
        ("payment.process", "WARNING"),
        ("webhook.send", "WARNING"),
    ]
    assert orphaned[0]["payment_id"] == str(report.payment.payment_id)
    assert lines[-1] == lines[-1] | {"action": "diag.summary", "exit_code": 1, "count": 2}


# --- errors --------------------------------------------------------------------------------


class _Orig(Exception):
    def __init__(self, sqlstate: object) -> None:
        super().__init__(f"secret {PASSWORD} in a message")
        self.sqlstate = sqlstate


def test_db_error_keeps_class_and_sqlstate_only() -> None:
    wrapped = DBAPIError("SELECT secret", {"p": PASSWORD}, _Orig("57014"))
    failure = diag.db_error(wrapped)
    assert (failure.source, failure.error) == ("database", "_Orig")
    assert str(failure) == "database: _Orig (SQLSTATE 57014)"
    assert PASSWORD not in str(failure)


@pytest.mark.parametrize("code", [None, "", "5701", "57O14x", 57014, "drop table"])
def test_db_error_ignores_a_malformed_sqlstate(code: object) -> None:
    failure = diag.db_error(DBAPIError("SELECT 1", None, _Orig(code)))
    assert str(failure) == "database: _Orig"


def test_db_error_of_a_socket_error() -> None:
    failure = diag.db_error(ConnectionRefusedError(111, "Connect call failed ('10.0.0.1', 5432)"))
    assert str(failure) == "database: ConnectionRefusedError"


def test_settings_error() -> None:
    failure = diag.settings_error(ConfigError("secret 'db_worker_password' is missing"))
    assert str(failure) == "configuration: secret 'db_worker_password' is missing"
    with pytest.raises(ValidationError) as caught:
        DiagSettings(db_port="not a port " + PASSWORD)  # type: ignore[arg-type]
    failure = diag.settings_error(caught.value)
    assert str(failure) == "configuration: invalid db_port"
    assert PASSWORD not in str(failure)


# --- settings and engine -------------------------------------------------------------------


@pytest.fixture
def secrets_dir(tmp_path: Path) -> Path:
    for name, value in {
        "db_worker_password": PASSWORD,
        "db_diag_password": "1" * 64,
        "db_api_password": "2" * 64,
        "amqp_password": "3" * 64,
        "db_migrator_password": "4" * 64,
    }.items():
        (tmp_path / name).write_text(value, encoding="utf-8")
    return tmp_path


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "DIAG_DB_USER",
        "DIAG_DB_PASSWORD_SECRET",
        "DB_HOST",
        "DB_PORT",
        "DB_NAME",
        "SECRETS_DIR",
        "AMQP_HOST",
        "AMQP_PORT",
        "AMQP_USER",
        "AMQP_VHOST",
    ):
        monkeypatch.delenv(name, raising=False)


def test_diag_settings_default_to_the_read_only_role(secrets_dir: Path) -> None:
    settings = DiagSettings(secrets_dir=secrets_dir)
    assert (settings.diag_db_user, settings.diag_db_password_secret) == (
        "payments_diag",
        "db_diag_password",
    )
    assert settings.load_db_password().get_secret_value() == "1" * 64
    assert settings.load_amqp_password().get_secret_value() == "3" * 64


def test_diag_settings_ignore_the_worker_role_of_the_container(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The consumer's own DB_USER and secret are the worker's: diagnostics never inherit them.
    monkeypatch.setenv("DB_USER", "payments_worker")
    monkeypatch.setenv("DB_PASSWORD_SECRET", "db_worker_password")
    settings = DiagSettings(secrets_dir=secrets_dir)
    assert settings.diag_db_user == "payments_diag"
    assert settings.load_db_password().get_secret_value() == "1" * 64


def test_diag_settings_from_their_own_variables(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A stack without the read-only role (compose.test.yaml) names the worker's explicitly.
    monkeypatch.setenv("DIAG_DB_USER", "payments_worker")
    monkeypatch.setenv("DIAG_DB_PASSWORD_SECRET", "db_worker_password")
    settings = DiagSettings(secrets_dir=secrets_dir)
    assert (settings.diag_db_user, settings.diag_db_password_secret) == (
        "payments_worker",
        "db_worker_password",
    )
    assert settings.load_db_password().get_secret_value() == PASSWORD


@pytest.mark.parametrize(
    ("user", "secret"),
    [
        ("payments_worker", "db_api_password"),
        ("payments_worker", "db_diag_password"),
        ("payments_api", "db_worker_password"),
        ("payments_api", "db_diag_password"),
        ("payments_diag", "db_worker_password"),
        ("payments_diag", "db_api_password"),
    ],
)
def test_diag_settings_refuse_another_roles_secret(user: str, secret: str) -> None:
    with pytest.raises((ConfigError, ValidationError), match=f"DIAG_DB_USER {user} goes with"):
        DiagSettings(diag_db_user=user, diag_db_password_secret=secret)


@pytest.mark.parametrize("secret", sorted(DIAG_DB_PASSWORD_SECRETS))
def test_diag_settings_pairing(secrets_dir: Path, secret: str) -> None:
    # every known role with its own secret; a role of an isolated database takes any of them
    user = next(role for role, paired in DIAG_ROLE_SECRETS.items() if paired == secret)
    assert DiagSettings(diag_db_user=user, diag_db_password_secret=secret).diag_db_user == user
    other = DiagSettings(diag_db_user="diag_it_1f2e", diag_db_password_secret=secret)
    assert other.diag_db_user == "diag_it_1f2e"


@pytest.mark.parametrize("secret", ["db_migrator_password", "db_admin_password", "api_key", "../x"])
def test_diag_settings_refuse_other_secrets(secret: str) -> None:
    with pytest.raises((ConfigError, ValidationError), match="DIAG_DB_PASSWORD_SECRET"):
        DiagSettings(diag_db_user="diag_it_1f2e", diag_db_password_secret=secret)


@pytest.mark.parametrize("user", ["postgres", "payments_admin", "migrator", "payments_test"])
def test_diag_settings_refuse_owner_and_superuser(user: str) -> None:
    with pytest.raises((ConfigError, ValidationError), match="DIAG_DB_USER must not be"):
        DiagSettings(diag_db_user=user)


def test_diag_settings_refuse_guest() -> None:
    with pytest.raises((ConfigError, ValidationError), match="guest"):
        DiagSettings(amqp_user="guest")


async def test_engine_is_read_only_bounded_and_quiet(secrets_dir: Path) -> None:
    settings = DiagSettings(secrets_dir=secrets_dir, db_host="db.internal", db_port=6543)
    engine = diag.diag_engine(settings, settings.load_db_password())
    try:
        assert (engine.url.username, engine.url.host, engine.url.port) == (
            "payments_diag",
            "db.internal",
            6543,
        )
        assert isinstance(engine.pool, NullPool)
        assert engine.echo is False
        assert engine.sync_engine.hide_parameters is True
        assert PASSWORD not in repr(engine)
    finally:
        await engine.dispose()


def test_engine_session_settings(secrets_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_engine(url: object, **kwargs: Any) -> object:
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(diag, "create_async_engine", fake_engine)
    settings = DiagSettings(secrets_dir=secrets_dir)
    diag.diag_engine(settings, settings.load_db_password())
    assert captured["connect_args"] == {
        "timeout": 5.0,
        "server_settings": {
            "application_name": "payments-diag",
            "default_transaction_read_only": "on",
            "statement_timeout": "5s",
            "lock_timeout": "5s",
            "idle_in_transaction_session_timeout": "30s",
            "timezone": "UTC",
        },
    }


# --- broker probe --------------------------------------------------------------------------


@dataclass
class _Declared:
    message_count: int | None
    consumer_count: int | None


@dataclass
class _Queue:
    declaration_result: _Declared


@dataclass
class _Channel:
    queues: dict[str, _Declared]
    is_closed: bool = False
    declared: list[tuple[str, bool]] = field(default_factory=list)

    async def declare_queue(
        self,
        name: str,
        *,
        passive: bool,
        timeout: float,  # noqa: ASYNC109 - the signature of aio-pika
    ) -> _Queue:
        self.declared.append((name, passive))
        if name not in self.queues:
            self.is_closed = True  # the broker closes the channel on 404
            raise ChannelNotFoundEntity(f"NOT_FOUND - no queue '{name}'")
        return _Queue(self.queues[name])

    async def close(self) -> None:
        self.is_closed = True


@dataclass
class _Connection:
    queues: dict[str, _Declared]
    channels: list[_Channel] = field(default_factory=list)
    closed: bool = False

    async def channel(self, *, publisher_confirms: bool) -> _Channel:
        assert publisher_confirms is False
        channel = _Channel(self.queues)
        self.channels.append(channel)
        return channel

    async def close(self) -> None:
        self.closed = True


async def test_amqp_probe_uses_passive_declarations(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import aio_pika

    connection = _Connection(
        {"payments.new": _Declared(4, 1), "payments.dlq": _Declared(None, None)}
    )
    seen: dict[str, Any] = {}

    async def connect(**kwargs: Any) -> _Connection:
        seen.update(kwargs)
        return connection

    monkeypatch.setattr(aio_pika, "connect", connect)
    settings = DiagSettings(secrets_dir=secrets_dir, amqp_host="mq", amqp_vhost="pay")
    probe = diag.AmqpProbe(settings, SecretStr("p" * 64), timeout=1.5)
    result = await probe.queues(["payments.new", "payments.absent", "payments.dlq"])
    assert result == {
        "payments.new": QueueStats(4, 1),
        "payments.absent": None,
        "payments.dlq": QueueStats(0, 0),
    }
    assert {key: seen[key] for key in ("host", "login", "virtualhost", "timeout")} == {
        "host": "mq",
        "login": "payments",
        "virtualhost": "pay",
        "timeout": 1.5,
    }
    assert seen["password"] == "p" * 64
    assert "url" not in seen
    assert all(channel.is_closed for channel in connection.channels)
    assert [channel.declared for channel in connection.channels] == [
        [("payments.new", True)],
        [("payments.absent", True)],
        [("payments.dlq", True)],
    ]
    assert connection.closed


@dataclass
class FakeBroker:
    queues_result: dict[str, QueueStats | None] = field(
        default_factory=lambda: dict(HEALTHY_BROKER.queues)
    )
    error: BaseException | None = None
    asked: list[tuple[str, ...]] = field(default_factory=list)

    async def queues(self, names: Sequence[str]) -> dict[str, QueueStats | None]:
        self.asked.append(tuple(names))
        if self.error is not None:
            raise self.error
        return self.queues_result


async def test_probe_broker() -> None:
    assert await diag.probe_broker(None) == BrokerReport("skipped")
    broker = FakeBroker()
    assert (await diag.probe_broker(broker)).queues == HEALTHY_BROKER.queues
    assert broker.asked == [diag.QUEUES]


@pytest.mark.parametrize(
    "error",
    [
        AMQPConnectionError(f"amqp://payments:{PASSWORD}@rabbitmq"),
        ConnectionRefusedError(111, "refused"),
        TimeoutError(),
        RuntimeError(f"unexpected state of amqp://payments:{PASSWORD}@rabbitmq"),
        KeyError("x-queue-type"),
    ],
)
async def test_probe_broker_failure_keeps_the_class_name_only(error: BaseException) -> None:
    report = await diag.probe_broker(FakeBroker(error=error))
    assert report == BrokerReport("unavailable", error=type(error).__name__)


# --- the CLI -------------------------------------------------------------------------------


@dataclass
class FakeDatabase:
    result: DbSummary = field(default_factory=make_summary)
    reports: tuple[PaymentReport, ...] = ()
    truncated: bool = False
    error: BaseException | None = None
    delay: float = 0.0
    calls: list[tuple[str, Any]] = field(default_factory=list)

    async def summary(self, *, stuck_limit: int, window_seconds: int) -> DbSummary:
        self.calls.append(("summary", (stuck_limit, window_seconds)))
        await self._maybe_fail()
        return self.result

    async def payments(self, ident: UUID) -> diag.Matches:
        self.calls.append(("payments", ident))
        await self._maybe_fail()
        return diag.Matches(self.reports, self.truncated)

    async def _maybe_fail(self) -> None:
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.error is not None:
            raise self.error


def run(
    *argv: str, database: diag.Database | None = None, broker: diag.BrokerProbe | None = None
) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = diag.main(list(argv), database=database, broker=broker, out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def test_parse_options_defaults() -> None:
    options = diag.parse_options([])
    assert options == diag.Options("table", None, True, 20, 60)


def test_parse_options() -> None:
    payment = uuid7()
    options = diag.parse_options(["--json", "--payment", str(payment), "--limit", "1000"])
    # a payment lookup never needs the broker
    assert options == diag.Options("json", payment, False, 1000, 60)
    assert diag.parse_options(["--log", "--no-broker", "--window-minutes", "10080"]) == (
        diag.Options("log", None, False, 20, 10080)
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["--json", "--log"],
        ["--payment", "not-a-uuid"],
        ["--limit", "0"],
        ["--limit", "1001"],
        ["--limit", "x"],
        ["--window-minutes", "0"],
        ["--window-minutes", "10081"],
        ["--unknown"],
    ],
)
def test_bad_usage_exits_with_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        diag.main(argv, database=FakeDatabase(), broker=FakeBroker())
    assert caught.value.code == diag.EXIT_USAGE
    assert "usage:" in capsys.readouterr().err


def test_cli_healthy_table() -> None:
    database = FakeDatabase()
    code, out, err = run(
        "--limit", "7", "--window-minutes", "15", database=database, broker=FakeBroker()
    )
    assert (code, err) == (0, "")
    assert out.startswith("diag summary at ")
    assert database.calls == [("summary", (7, 900))]


def test_cli_attention_json() -> None:
    summary, _, _ = _attention()
    broker = FakeBroker({rabbit.QUEUE_WORK: QueueStats(0, 1), rabbit.QUEUE_DLQ: QueueStats(2, 0)})
    code, out, _ = run("--json", database=FakeDatabase(summary), broker=broker)
    assert code == diag.EXIT_ATTENTION
    assert json.loads(out)["dlq_depth"] == 2


def test_cli_broker_down_is_incomplete_unless_something_failed() -> None:
    down = FakeBroker(error=ConnectionRefusedError(111, "refused"))
    code, out, _ = run(database=FakeDatabase(), broker=down)
    assert code == diag.EXIT_UNAVAILABLE
    assert "unavailable (ConnectionRefusedError)" in out
    summary, _, _ = _attention()
    assert run(database=FakeDatabase(summary), broker=down)[0] == diag.EXIT_ATTENTION


def test_cli_no_broker_never_reads_amqp_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))  # no amqp_password there
    code, out, err = run("--no-broker", database=FakeDatabase())
    assert (code, err) == (0, "")
    assert "skipped (--no-broker)" in out


@pytest.fixture
def restore_logging() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level, raise_exceptions = root.handlers[:], root.level, logging.raiseExceptions
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    logging.raiseExceptions = raise_exceptions


def test_cli_log(capsys: pytest.CaptureFixture[str], restore_logging: None) -> None:
    code, out, err = run("--log", database=FakeDatabase(), broker=FakeBroker())
    assert (code, out, err) == (0, "", "")
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    _assert_safe(lines)
    assert {line["service"] for line in lines} == {"diag"}
    assert lines[-1]["action"] == "diag.summary"


def test_cli_payment_table_json_log(
    capsys: pytest.CaptureFixture[str], restore_logging: None
) -> None:
    report = _chain()
    database = FakeDatabase(reports=(report,))
    ident = report.rows[1].message_id
    code, out, _ = run("--payment", str(ident), database=database)
    assert code == 1
    assert "overdue" in out
    assert database.calls == [("payments", ident)]
    code, out, _ = run("--json", "--payment", str(ident), database=database)
    assert (code, json.loads(out)["exit_code"]) == (1, 1)
    code, out, _ = run("--log", "--payment", str(ident), database=database)
    assert (code, out) == (1, "")
    assert '"action":"diag.outbox.row"' in capsys.readouterr().out


def test_cli_payment_not_found() -> None:
    ident = uuid4()
    code, out, _ = run("--payment", str(ident), database=FakeDatabase())
    assert code == diag.EXIT_NOT_FOUND
    assert out.strip() == f"diag: no payment, outbox row, event or request with ID {ident}"
    code, out, _ = run("--json", "--payment", str(ident), database=FakeDatabase())
    assert code == diag.EXIT_NOT_FOUND
    assert out.startswith("diag: no payment")


def test_cli_payment_matching_several_payments(
    capsys: pytest.CaptureFixture[str], restore_logging: None
) -> None:
    database = FakeDatabase(reports=(make_report(), make_report()))
    code, out, _ = run("--payment", str(uuid4()), database=database)
    assert code == diag.EXIT_OK
    assert out.startswith("the ID matches 2 payments")
    database = FakeDatabase(reports=(make_report(), _waiting("pending", "not_ready", 900)))
    code, out, _ = run("--json", "--payment", str(uuid4()), database=database)
    assert code == diag.EXIT_ATTENTION
    assert json.loads(out)["matches"] == 2
    assert json.loads(out)["truncated"] is False


@pytest.mark.parametrize("output", ["table", "json", "log"])
def test_cli_payment_with_more_matches_than_shown(
    capsys: pytest.CaptureFixture[str], restore_logging: None, output: str
) -> None:
    reports = tuple(make_report() for _ in range(diag.MAX_MATCHES))
    database = FakeDatabase(reports=reports, truncated=True)
    flags = {"table": [], "json": ["--json"], "log": ["--log"]}[output]
    code, out, _ = run(*flags, "--payment", str(uuid4()), database=database)
    assert code == diag.EXIT_OK
    if output == "table":
        assert out.startswith(
            f"the ID matches more than {diag.MAX_MATCHES} payments: "
            f"only the first {diag.MAX_MATCHES} shown"
        )
    elif output == "json":
        assert (json.loads(out)["matches"], json.loads(out)["truncated"]) == (
            diag.MAX_MATCHES,
            True,
        )
    else:
        logged = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        [cut] = [line for line in logged if line["action"] == "diag.payments.truncated"]
        assert (cut["level"], cut["count"], cut["state"]) == (
            "WARNING",
            diag.MAX_MATCHES,
            "truncated",
        )


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(111, f"secret {PASSWORD}"),
        DBAPIError("SELECT", {"secret": PASSWORD}, _Orig("57014")),
    ],
)
def test_cli_database_error(error: BaseException) -> None:
    code, out, err = run("--no-broker", database=FakeDatabase(error=error))
    assert (code, out) == (diag.EXIT_UNAVAILABLE, "")
    assert err.startswith("diag: cannot read database: ")
    assert PASSWORD not in err


def test_cli_database_error_is_logged_in_log_mode(
    capsys: pytest.CaptureFixture[str], restore_logging: None
) -> None:
    error = DBAPIError("SELECT", None, _Orig("28P01"))
    code, _, err = run("--log", "--no-broker", database=FakeDatabase(error=error))
    assert code == diag.EXIT_UNAVAILABLE
    assert "SQLSTATE 28P01" in err
    line = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert line == line | {
        "action": "diag.unavailable",
        "level": "ERROR",
        "component": "database",
        "error_code": "_Orig",
        "exit_code": 3,
    }


def test_cli_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(diag, "RUN_TIMEOUT_SECONDS", 0.01)
    code, _, err = run("--payment", str(uuid4()), database=FakeDatabase(delay=5))
    assert code == diag.EXIT_UNAVAILABLE
    assert err.strip() == "diag: cannot read database: no answer within 0.01 s"


def test_cli_missing_secret(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    code, out, err = run("--no-broker")
    assert (code, out) == (diag.EXIT_UNAVAILABLE, "")
    assert err.strip() == "diag: cannot read configuration: secret 'db_diag_password' is missing"


def test_cli_missing_amqp_secret(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    code, _, err = run(database=FakeDatabase())
    assert code == diag.EXIT_UNAVAILABLE
    assert "secret 'amqp_password' is missing" in err


def test_cli_invalid_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DIAG_DB_PASSWORD_SECRET", "db_migrator_password")
    code, _, err = run("--no-broker")
    assert code == diag.EXIT_UNAVAILABLE
    assert "DIAG_DB_PASSWORD_SECRET must be one of" in err


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def test_cli_against_a_closed_port(secrets_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", str(_free_port()))
    code, out, err = run("--no-broker")
    assert (code, out) == (diag.EXIT_UNAVAILABLE, "")
    assert err.startswith("diag: cannot read database: ")
    assert "1" * 64 not in err  # db_diag_password, the default
    assert PASSWORD not in err


def test_module_runs_as_a_script() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "payments.tools.diag", "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0
    assert "Exit codes: 0 ok, 1 attention" in result.stdout
