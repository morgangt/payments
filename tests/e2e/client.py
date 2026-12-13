"""HTTP and database views of payments for the E2E scenarios (spec §3, §4.1).

Every helper takes :class:`~tests.e2e.target.Endpoints`: the host-side
:class:`~tests.e2e.stack.Stack` or a :class:`~tests.e2e.target.Target` of the ``qa`` container.
"""

from __future__ import annotations

import contextlib
import uuid
from collections import Counter
from collections.abc import Iterator, Sequence
from typing import Any, Final

import httpx
from tools import smoke

from tests.e2e.stack import wait_for
from tests.e2e.target import Endpoints

REQUEST_SECONDS: Final = 10.0  # no request may hang longer (test plan OPS-06, OPS-11)
CONNECT_SECONDS: Final = 2.0
WEBHOOK_URL: Final = smoke.DEFAULT_WEBHOOK_URL  # the mock on the delivery network
PAYMENTS_PATH: Final = smoke.PAYMENTS_PATH
FINAL_STATUSES: Final = smoke.FINAL_STATUSES
RETRY_AFTER: Final = "2"  # spec §3.5
SETTLED: Final = frozenset({"delivered", "dead_letter"})


def new_key(label: str) -> str:
    """A fresh ``Idempotency-Key``; the label tells the scenario in diagnostics."""
    return f"e2e-{label}-{uuid.uuid4().hex}"


def body(amount: str = "100.00", *, label: str = "e2e") -> dict[str, Any]:
    return {
        "amount": amount,
        "currency": smoke.CURRENCY,
        "description": f"e2e {label}",
        "metadata": {"source": "e2e", "scenario": label},
        "webhook_url": WEBHOOK_URL,
    }


def _timeout() -> httpx.Timeout:
    return httpx.Timeout(REQUEST_SECONDS, connect=CONNECT_SECONDS)


@contextlib.contextmanager
def api_client(stack: Endpoints) -> Iterator[httpx.Client]:
    """A client of the stack's API with its key; the address is looked up now (it changes
    when containers are recreated)."""
    with httpx.Client(
        base_url=stack.api_url(),
        headers={"X-API-Key": stack.api_key().reveal()},
        timeout=_timeout(),
        trust_env=False,
        follow_redirects=False,
    ) as client:
        yield client


@contextlib.contextmanager
def mock_client(stack: Endpoints) -> Iterator[httpx.Client]:
    """A client of the mock's read-only routes; the API key is never sent there."""
    with httpx.Client(
        base_url=stack.mock_url(), timeout=_timeout(), trust_env=False, follow_redirects=False
    ) as client:
        yield client


def check_headers(response: httpx.Response) -> httpx.Response:
    """Every API answer has a UUID ``X-Request-ID`` and ``Cache-Control: no-store`` (§3)."""
    uuid.UUID(response.headers["x-request-id"])
    assert response.headers.get("cache-control") == "no-store"
    return response


def post(client: httpx.Client, key: str, data: dict[str, Any] | None = None) -> httpx.Response:
    response = client.post(
        PAYMENTS_PATH, json=data if data is not None else body(), headers={"Idempotency-Key": key}
    )
    return check_headers(response)


def get(client: httpx.Client, payment_id: str) -> httpx.Response:
    return check_headers(client.get(f"{PAYMENTS_PATH}/{uuid.UUID(payment_id)}"))


def create(client: httpx.Client, key: str, data: dict[str, Any] | None = None) -> dict[str, Any]:
    """POST a new payment: 202, a fresh payment, ``pending``."""
    response = post(client, key, data)
    assert response.status_code == 202, response.text
    assert response.headers.get("idempotency-replayed") == "false"
    payment: dict[str, Any] = response.json()
    assert payment["status"] == "pending"
    assert response.headers.get("location") == f"{PAYMENTS_PATH}/{payment['payment_id']}"
    return payment


def assert_unavailable(response: httpx.Response) -> None:
    """503 ``service_unavailable`` as problem+json with ``Retry-After: 2`` (spec §3.5)."""
    assert response.status_code == 503, response.text
    assert response.headers.get("retry-after") == RETRY_AFTER
    assert response.headers.get("content-type", "").startswith("application/problem+json")
    assert response.json()["code"] == "service_unavailable"


# --- database views ---------------------------------------------------------------------------


def uuid_list(ids: Sequence[str]) -> str:
    """A SQL list of UUID literals; every value is parsed first, so nothing else gets in."""
    if not ids:
        raise ValueError("no payment IDs")
    return ", ".join(f"'{uuid.UUID(value)}'::uuid" for value in ids)


def payment_rows(stack: Endpoints, ids: Sequence[str]) -> list[dict[str, Any]]:
    """Status, delivery and timing of the payments, latency in seconds (§9.7)."""
    return stack.sql(
        "SELECT id::text AS id, status, webhook_status, event_id::text AS event_id,"  # noqa: S608 - parsed UUIDs only
        " created_at, delivered_at,"
        " extract(epoch FROM delivered_at - created_at)::float8 AS latency"
        f" FROM payments WHERE id IN ({uuid_list(ids)}) ORDER BY created_at"
    )


def outbox_rows(stack: Endpoints, ids: Sequence[str]) -> list[dict[str, Any]]:
    return stack.sql(
        "SELECT id::text AS id, payment_id::text AS payment_id, kind, attempt,"  # noqa: S608 - parsed UUIDs only
        " publish_attempts, last_publish_error IS NOT NULL AS publish_failed,"
        " published_at IS NOT NULL AS published,"
        " handled_at IS NOT NULL AS handled"
        f" FROM outbox WHERE payment_id IN ({uuid_list(ids)}) ORDER BY created_at, id"
    )


def settle_span_seconds(stack: Endpoints, ids: Sequence[str]) -> float:
    """Database time from the first ``created_at`` to the last ``delivered_at`` (§9.7)."""
    span = stack.sql(
        "SELECT extract(epoch FROM max(delivered_at) - min(created_at))::float8 AS span"  # noqa: S608 - parsed UUIDs only
        f" FROM payments WHERE id IN ({uuid_list(ids)})"
    )[0]["span"]
    if span is None:
        raise AssertionError("no delivered payment to measure")
    return float(span)


def stuck_rows(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Work rows never handled: a quarantined message leaves exactly that behind (§6.1)."""
    return [row for row in rows if not row["kind"].endswith(".dead") and not row["handled"]]


def settled(rows: Sequence[dict[str, Any]], count: int) -> bool:
    """All ``count`` payments have a final status and a settled delivery."""
    return len(rows) == count and all(
        row["status"] in FINAL_STATUSES and row["webhook_status"] in SETTLED for row in rows
    )


def state_counts(rows: Sequence[dict[str, Any]]) -> dict[str, int]:
    """Payments by ``<status>/<delivery state>``, sorted; no identifiers.

    Both parts are lowercase database enums, so the keys are field names the E2E summary allows.
    """
    counts = Counter(f"{row['status']}/{row['webhook_status']}" for row in rows)
    return dict(sorted(counts.items()))


def describe(rows: Sequence[dict[str, Any]]) -> str:
    """:func:`state_counts` as text, for wait diagnostics."""
    return ", ".join(f"{name}: {n}" for name, n in state_counts(rows).items()) or "no rows"


def wait_settled(stack: Endpoints, ids: Sequence[str], *, timeout: float) -> list[dict[str, Any]]:
    """Wait until every payment is final and its delivery settled; return their rows."""

    def probe() -> list[dict[str, Any]] | None:
        rows = payment_rows(stack, ids)
        return rows if settled(rows, len(ids)) else None

    return wait_for(
        probe,
        timeout=timeout,
        interval=2.0,
        what=f"final status and settled delivery of {len(ids)} payment(s)",
        detail=lambda: describe(payment_rows(stack, ids)),
    )


def assert_delivered_once(stack: Endpoints, rows: Sequence[dict[str, Any]]) -> None:
    """Every payment delivered, nothing stuck in the outbox, one effect per event at the mock."""
    assert [row["webhook_status"] for row in rows] == ["delivered"] * len(rows), describe(rows)
    assert stuck_rows(outbox_rows(stack, [row["id"] for row in rows])) == []
    with mock_client(stack) as mock:
        for row in rows:
            response = mock.get(f"/internal/events/{uuid.UUID(row['event_id'])}")
            assert response.status_code == 200
            event = response.json()
            assert (event["payment_id"], event["status"], event["effects"]) == (
                row["id"],
                row["status"],
                1,
            )
