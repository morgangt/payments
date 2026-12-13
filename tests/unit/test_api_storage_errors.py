"""Database errors as the client sees them: the real repository behind the ASGI app (§3.3, §3.5).

The engine is a stand-in that fails where a test tells it to: on connect, or on the COMMIT of
T1, before or after the commit took effect. Everything between the HTTP request and the
engine is the production code, so the status, ``Retry-After`` and the replay after an unknown
COMMIT outcome are those a client gets.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace, TracebackType
from typing import Any, Final
from uuid import uuid7

import asyncpg
import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.dml import Insert

from payments.adapters.urlpolicy import UrlPolicy
from payments.api.app import create_app
from payments.api.routes import ApiDeps
from payments.application.create_payment import CreatePayment
from payments.application.get_payment import GetPayment
from payments.db.models import payments
from payments.db.repo import PgPaymentRepository
from payments.domain.constants import AppEnv, WebhookUrlPolicy
from tests.api_support import API_KEY, BODY, HEADERS, URL, client, post

pytestmark = pytest.mark.unit


_DIALECT: Final = postgresql.dialect()  # type: ignore[no-untyped-call]


class _Orig(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__("server text")
        self.sqlstate = sqlstate


def _wrapped(sqlstate: str) -> sa_exc.DBAPIError:
    return sa_exc.OperationalError("COMMIT", {}, _Orig(sqlstate), hide_parameters=True)


class _Result:
    def __init__(self, row: Any = None) -> None:
        self._row = row

    def one_or_none(self) -> Any:
        return self._row


class _Engine:
    """Stores the rows of a committed T1 by key; fails a connect or the next COMMIT."""

    def __init__(
        self,
        *,
        connect_error: BaseException | None = None,
        commit_error: BaseException | None = None,
        durable: bool = False,
    ) -> None:
        self.connect_error = connect_error
        self.commit_error = commit_error
        self.durable = durable  # the failed COMMIT took effect all the same
        self.rows: dict[str, SimpleNamespace] = {}
        self.pending: list[SimpleNamespace] = []

    def connect(self) -> _Connection:
        if self.connect_error is not None:
            raise self.connect_error
        return _Connection(self)

    def commit(self) -> None:
        pending, self.pending = self.pending, []
        error, self.commit_error = self.commit_error, None
        if error is None or self.durable:
            self.rows.update((row.key, row) for row in pending)
        if error is not None:
            raise error


class _Transaction:
    def __init__(self, engine: _Engine) -> None:
        self._engine = engine

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if kind is None:
            self._engine.commit()
        else:
            self._engine.pending.clear()


class _Connection:
    def __init__(self, engine: _Engine) -> None:
        self._engine = engine

    async def __aenter__(self) -> _Connection:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def begin(self) -> _Transaction:
        return _Transaction(self._engine)

    async def execute(self, statement: Any) -> _Result:
        if isinstance(statement, sa.Select):
            [key] = statement.compile(dialect=_DIALECT).params.values()
            return _Result(self._engine.rows.get(key))
        if isinstance(statement, Insert) and statement.table is payments:
            values = statement.compile(dialect=_DIALECT).params
            row = SimpleNamespace(
                key=values["idempotency_key"],
                id=values["id"],
                request_hash=values["request_hash"],
                status=values["status"],
                created_at=datetime(2026, 12, 13, 12, 0, tzinfo=UTC),
            )
            self._engine.pending.append(row)
            return _Result(row)
        return _Result()  # the outbox row, NOTIFY


def _client(engine: _Engine) -> httpx.AsyncClient:
    repo = PgPaymentRepository(engine)  # type: ignore[arg-type]
    policy = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)
    deps = ApiDeps(repo=repo, create=CreatePayment(repo, policy), get=GetPayment(repo))
    return client(create_app(deps, API_KEY.encode()))


def _problem(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["code"] == code
    assert "server text" not in response.text


# Every transient class of the shared list, including those only the worker retried before.
TRANSIENT = [
    "40000",
    "40001",
    "40003",
    "40P01",
    "57000",
    "57014",
    "57P01",
    "57P04",
    "25P03",
    "25P04",
    "58000",
    "58030",
    "08006",
    "53300",
]
# 40002 is an integrity violation reported as a rollback: it repeats like class 23.
PERMANENT = ["XX000", "58P01", "58P02", "42501", "23514", "40002"]


@pytest.mark.parametrize("sqlstate", TRANSIENT)
async def test_transient_failure_of_t1_is_a_503_with_retry_after(sqlstate: str) -> None:
    engine = _Engine(commit_error=_wrapped(sqlstate))
    async with _client(engine) as c:
        response = await post(c)
    _problem(response, 503, "service_unavailable")
    assert response.headers["retry-after"] == "2"


@pytest.mark.parametrize("sqlstate", TRANSIENT)
async def test_transient_failure_of_a_read_is_a_503_with_retry_after(sqlstate: str) -> None:
    engine = _Engine(connect_error=_wrapped(sqlstate))
    async with _client(engine) as c:
        response = await c.get(f"{URL}/{uuid7()}", headers=HEADERS)
    _problem(response, 503, "service_unavailable")
    assert response.headers["retry-after"] == "2"


@pytest.mark.parametrize("sqlstate", PERMANENT)
async def test_failure_a_retry_cannot_fix_is_a_500(sqlstate: str) -> None:
    for engine in (
        _Engine(commit_error=_wrapped(sqlstate)),
        _Engine(connect_error=_wrapped(sqlstate)),
    ):
        async with _client(engine) as c:
            response = await post(c)
        _problem(response, 500, "internal_error")
        assert "retry-after" not in response.headers


@pytest.mark.parametrize(
    "error",
    [
        _wrapped("40003"),
        asyncpg.exceptions.StatementCompletionUnknownError("x"),
        _wrapped("08006"),
        asyncpg.exceptions.AdminShutdownError("x"),
    ],
    ids=["40003", "40003-driver", "08006", "57P01-driver"],
)
async def test_commit_that_took_effect_is_replayed_on_the_retry(error: BaseException) -> None:
    # The outcome of COMMIT is unknown to the API; the payment is durable. The 503 tells the
    # client to repeat with the same key (§3.3 items 6, 7), which returns the same payment.
    engine = _Engine(commit_error=error, durable=True)
    async with _client(engine) as c:
        lost = await post(c, key="unknown-outcome")
        retry = await post(c, key="unknown-outcome")
    _problem(lost, 503, "service_unavailable")
    assert retry.status_code == 202
    assert retry.headers["idempotency-replayed"] == "true"
    [row] = engine.rows.values()
    assert retry.json()["payment_id"] == str(row.id)


async def test_commit_that_did_not_take_effect_is_created_on_the_retry() -> None:
    engine = _Engine(commit_error=_wrapped("40003"))
    async with _client(engine) as c:
        lost = await post(c, key="unknown-outcome")
        assert engine.rows == {}
        retry = await post(c, key="unknown-outcome")
    _problem(lost, 503, "service_unavailable")
    assert retry.status_code == 202
    assert retry.headers["idempotency-replayed"] == "false"
    [row] = engine.rows.values()
    assert json.loads(retry.text)["payment_id"] == str(row.id)


@pytest.mark.parametrize("durable", [True, False], ids=["committed", "rolled_back"])
async def test_another_body_after_an_unknown_outcome_is_a_conflict_or_new(durable: bool) -> None:
    # The key belongs to the first request once its T1 is durable, whatever the client heard:
    # a different body with it is a 409 (§3.3 item 6), and the stored payment is unchanged.
    engine = _Engine(commit_error=_wrapped("40003"), durable=durable)
    other = BODY | {"amount": "1.00"}
    async with _client(engine) as c:
        lost = await post(c, key="unknown-outcome")
        retry = await post(c, other, key="unknown-outcome")
    _problem(lost, 503, "service_unavailable")
    if durable:
        _problem(retry, 409, "idempotency_conflict")
        assert "1500" not in retry.text and "1.00" not in retry.text
        assert len(engine.rows) == 1
    else:  # nothing was committed: the key is free, the other body is a new payment
        assert retry.status_code == 202
        assert retry.headers["idempotency-replayed"] == "false"
    [row] = engine.rows.values()
    assert row.key == "unknown-outcome"
