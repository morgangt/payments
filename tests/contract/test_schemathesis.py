"""QA-07: property-based requests generated from contracts/openapi.yaml, run in-process."""

from __future__ import annotations

from pathlib import Path

import pytest
import schemathesis
from hypothesis import HealthCheck, settings

from tests.api_support import API_KEY, build

CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "openapi.yaml"

schema = schemathesis.openapi.from_path(CONTRACT)
APP, _REPO = build()
schema.app = APP


@schemathesis.check
def service_headers(ctx: object, response: schemathesis.Response, case: schemathesis.Case) -> None:
    headers = {k.lower(): v for k, v in response.headers.items()}
    assert headers.get("x-request-id"), "X-Request-ID missing"
    assert headers.get("cache-control") == ["no-store"], "Cache-Control must be no-store"


@pytest.mark.contract
@pytest.mark.case("QA-07")
@schema.parametrize()
@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
def test_contract_fuzzing(case: schemathesis.Case) -> None:
    # Business rules beyond JSON Schema (URL policy, canonical metadata size, exact cents)
    # legitimately reject some schema-valid bodies, so positive acceptance is not asserted.
    case.call_and_validate(
        headers={"X-API-Key": API_KEY},
        additional_checks=[service_headers],
        excluded_checks=[schemathesis.checks.positive_data_acceptance],
    )
