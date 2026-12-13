"""QA-01: the frozen contract and the application's own schema describe the same API."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from openapi_spec_validator import validate

from tests.api_support import build
from tests.contract.openapi_norm import normalize

pytestmark = [pytest.mark.contract, pytest.mark.case("QA-01")]

CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "openapi.yaml"


@pytest.fixture(scope="module")
def contract() -> dict[str, Any]:
    doc: dict[str, Any] = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    return doc


@pytest.fixture(scope="module")
def generated() -> dict[str, Any]:
    app, _ = build()
    return app.app.openapi()  # type: ignore[attr-defined, no-any-return]


def test_contract_is_valid_openapi_31(contract: dict[str, Any]) -> None:
    assert contract["openapi"] == "3.1.0"
    validate(contract)


def test_generated_schema_is_valid_openapi_31(generated: dict[str, Any]) -> None:
    validate(json.loads(json.dumps(generated)))


def test_same_paths_and_methods(contract: dict[str, Any], generated: dict[str, Any]) -> None:
    assert normalize(contract)["paths"].keys() == normalize(generated)["paths"].keys()


@pytest.mark.parametrize(
    ("path", "method"),
    [
        ("/api/v1/payments", "post"),
        ("/api/v1/payments/{payment_id}", "get"),
        ("/health/live", "get"),
        ("/health/ready", "get"),
    ],
)
def test_operation_matches(
    contract: dict[str, Any], generated: dict[str, Any], path: str, method: str
) -> None:
    expected = normalize(contract)["paths"][path][method]
    actual = normalize(generated)["paths"][path][method]
    for part in ("operationId", "parameters", "requestBody", "callbacks", "security"):
        assert actual[part] == expected[part], part
    assert actual["responses"].keys() == expected["responses"].keys()
    for code in expected["responses"]:
        assert actual["responses"][code] == expected["responses"][code], code


def test_security_is_global(contract: dict[str, Any], generated: dict[str, Any]) -> None:
    c, g = normalize(contract), normalize(generated)
    assert c["security"] == g["security"] == [{"ApiKeyAuth": []}]
    assert c["securitySchemes"] == g["securitySchemes"]


def test_whole_document_matches(contract: dict[str, Any], generated: dict[str, Any]) -> None:
    assert normalize(generated) == normalize(contract)


def test_docs_endpoints_are_not_routed() -> None:
    app, _ = build()
    paths = {getattr(route, "path", None) for route in app.app.routes}  # type: ignore[attr-defined]
    assert not paths & {"/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"}


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["components"]["schemas"]["Payment"]["properties"]["payment_id"].update(
            maxLength=5
        ),
        lambda d: d["components"]["schemas"]["Payment"]["properties"]["webhook"].update(
            default=None
        ),
        lambda d: d["components"]["schemas"]["Amount"].update(multipleOf=0.01),
        lambda d: d["components"]["schemas"]["Problem"]["properties"]["errors"].update(minItems=1),
        lambda d: d.update(jsonSchemaDialect="https://example.com/dialect"),
        lambda d: d["paths"]["/api/v1/payments/{payment_id}"].update(
            parameters=[
                {"name": "X-Extra", "in": "header", "required": True, "schema": {"type": "string"}}
            ]
        ),
    ],
)
def test_normalizer_sees_real_differences(
    contract: dict[str, Any], generated: dict[str, Any], mutate: Any
) -> None:
    import copy

    mutated = copy.deepcopy(contract)
    mutate(mutated)
    assert normalize(mutated) != normalize(generated)


def test_normalizer_rejects_unknown_keys(contract: dict[str, Any]) -> None:
    import copy

    from tests.contract.openapi_norm import UnknownKeyError

    for mutate in (
        lambda d: d["components"]["schemas"]["Amount"].update({"x-strict": True}),
        lambda d: d["paths"]["/api/v1/payments"]["post"]["parameters"][0].update(required=False),
    ):
        mutated = copy.deepcopy(contract)
        mutate(mutated)
        with pytest.raises(UnknownKeyError):
            normalize(mutated)
