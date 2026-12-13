"""QA-07: property-based requests generated from contracts/openapi.yaml, run in-process."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

import httpx
import jsonschema
import pytest
import schemathesis
import yaml
from hypothesis import HealthCheck, settings

from payments.domain.constants import FailureCode, PaymentStatus, WebhookStatus
from tests.api_support import API_KEY, BODY, HEADERS, URL, build
from tests.contract.openapi_norm import Normalizer

CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "openapi.yaml"

# Every 4xx the contract declares is a legitimate rejection of negative data; 413 in
# particular wins over a missing Idempotency-Key because the size check comes first (§3.1).
CONFIG = schemathesis.Config.from_dict(
    {
        "checks": {
            "negative_data_rejection": {
                "expected-statuses": ["400", "401", "409", "413", "415", "422"]
            }
        }
    }
)
schema = schemathesis.openapi.from_path(CONTRACT, config=CONFIG)
APP, REPO = build()
schema.app = APP


@schemathesis.check
def service_headers(ctx: object, response: schemathesis.Response, case: schemathesis.Case) -> None:
    headers = {k.lower(): v for k, v in response.headers.items()}
    assert headers.get("x-request-id"), "X-Request-ID missing"
    assert headers.get("cache-control") == ["no-store"], "Cache-Control must be no-store"


def _validate(case: schemathesis.Case, *, expect_5xx: bool = False) -> schemathesis.Response:
    # Business rules beyond JSON Schema (URL policy, canonical metadata size, exact cents)
    # legitimately reject some schema-valid bodies, so positive acceptance is not asserted.
    excluded = [schemathesis.checks.positive_data_acceptance]
    if expect_5xx:
        excluded.append(schemathesis.checks.not_a_server_error)
    return case.call_and_validate(
        headers={"X-API-Key": API_KEY},
        additional_checks=[service_headers],
        excluded_checks=excluded,
    )


@pytest.mark.contract
@pytest.mark.case("QA-07")
@schema.parametrize()
@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
def test_contract_fuzzing(case: schemathesis.Case) -> None:
    _validate(case)


def _seed(key: str, **changes: Any) -> str:
    async def create() -> str:
        transport = httpx.ASGITransport(app=APP)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.post(URL, json=BODY, headers={**HEADERS, "Idempotency-Key": key})
        payment_id: str = r.json()["payment_id"]
        return payment_id

    payment_id = asyncio.run(create())
    if changes:
        REPO.finish(UUID(payment_id), **changes)
    return payment_id


_NOW = datetime(2026, 12, 11, 12, 0, 1, 250000, tzinfo=UTC)
STATES: dict[str, dict[str, Any]] = {
    "pending": {},
    "succeeded-retry": {
        "status": PaymentStatus.SUCCEEDED,
        "processed_at": _NOW,
        "event_id": uuid7(),
        "webhook_status": WebhookStatus.RETRY,
        "webhook_attempts": 1,
        "next_attempt_at": _NOW,
    },
    "succeeded-delivered": {
        "status": PaymentStatus.SUCCEEDED,
        "processed_at": _NOW,
        "event_id": uuid7(),
        "webhook_status": WebhookStatus.DELIVERED,
        "webhook_attempts": 1,
        "delivered_at": _NOW,
    },
    "failed-dead-letter": {
        "status": PaymentStatus.FAILED,
        "failure_code": FailureCode.PROCESSING_EXHAUSTED,
        "processed_at": _NOW,
        "event_id": uuid7(),
        "webhook_status": WebhookStatus.DEAD_LETTER,
        "webhook_attempts": 3,
    },
}


@pytest.mark.contract
@pytest.mark.case("QA-07")
@pytest.mark.parametrize("state", list(STATES))
def test_existing_payment_matches_contract(state: str) -> None:
    payment_id = _seed(f"seed-{state}", **STATES[state])
    case = schema["/api/v1/payments/{payment_id}"]["GET"].Case(
        path_parameters={"payment_id": payment_id}
    )
    response = _validate(case)
    assert response.status_code == 200


@pytest.mark.contract
@pytest.mark.case("QA-07")
def test_not_ready_matches_contract() -> None:
    REPO.is_ready = False
    try:
        # A declared 503 is still checked against the contract: body, headers, Retry-After.
        response = _validate(schema["/health/ready"]["GET"].Case(), expect_5xx=True)
    finally:
        REPO.is_ready = True
    assert response.status_code == 503
    assert response.headers["retry-after"] == ["2"]


def _examples(node: Any, path: str = "") -> Any:
    if isinstance(node, dict):
        if "schema" in node and "example" in node:
            yield path, node["schema"], node["example"]
        for key, value in node.items():
            yield from _examples(value, f"{path}/{key}")
    elif isinstance(node, list):
        for i, value in enumerate(node):
            yield from _examples(value, f"{path}/{i}")


@pytest.mark.contract
@pytest.mark.case("QA-01")
def test_contract_examples_match_their_schemas() -> None:
    doc = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    normalizer = Normalizer(doc)
    found = list(_examples(doc["paths"]))
    assert len(found) >= 2
    for _path, node_schema, example in found:
        jsonschema.validate(example, normalizer.schema(node_schema))
    for component in doc["components"]["schemas"].values():
        for example in component.get("examples", []):
            jsonschema.validate(example, normalizer.schema(component))
