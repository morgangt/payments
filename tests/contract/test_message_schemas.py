"""QA-02: JSON Schemas in contracts/messages agree with the envelope models."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid7

import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from payments.domain.constants import TaskKind
from payments.domain.messages import (
    EnvelopeRejected,
    InvalidMessageEnvelope,
    build_envelope,
    parse_work_envelope,
)

pytestmark = [pytest.mark.contract, pytest.mark.case("QA-02")]

SCHEMAS = Path(__file__).resolve().parents[2] / "contracts" / "messages"
NAMES = ["payment.process", "webhook.send", "payment.dead", "webhook.dead", "invalid.message"]


def _validator(name: str) -> Draft202012Validator:
    schema = json.loads((SCHEMAS / f"{name}.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def _model_accepts(name: str, data: dict[str, Any]) -> bool:
    try:
        if name == "invalid.message":
            InvalidMessageEnvelope.model_validate(data)
        elif name in {"payment.process", "webhook.send"}:
            parse_work_envelope(json.dumps(data).encode())
        else:
            build_envelope(
                **{
                    **{k: v for k, v in data.items() if k != "version"},
                    "kind": TaskKind(data["kind"]),
                }
            )
            if data.get("version") != 1:
                return False
    except EnvelopeRejected, ValidationError, ValueError, KeyError, TypeError:
        return False
    return True


def test_all_five_schemas_exist() -> None:
    assert sorted(p.stem for p in SCHEMAS.glob("*.json")) == sorted(NAMES)


@pytest.mark.parametrize("name", NAMES)
def test_examples_valid_for_schema_and_model(name: str) -> None:
    validator = _validator(name)
    examples = validator.schema["examples"]
    assert examples
    for example in examples:
        validator.validate(example)
        assert _model_accepts(name, example)


def _mutations(name: str, example: dict[str, Any]) -> list[dict[str, Any]]:
    variants: list[dict[str, Any]] = [
        {**example, "unexpected": 1},
        {**example, "version": 2},
        {**example, "version": "1"},
    ]
    optional = {"source_message_id"} if name == "invalid.message" else set()
    variants += [
        {k: v for k, v in example.items() if k != key} for key in example if key not in optional
    ]
    for key in ("message_id", "payment_id", "event_id", "source_message_id"):
        if key in example:
            variants.append({**example, key: str(uuid7()).upper()})
            variants.append({**example, key: "not-a-uuid"})
    if "attempt" in example:
        variants += [
            {**example, "attempt": 0},
            {**example, "attempt": 4},
            {**example, "attempt": "1"},
            {**example, "attempt": True},
        ]
    if "reason" in example:
        variants.append({**example, "reason": "something_else"})
    if "body_sha256" in example:
        variants.append({**example, "body_sha256": example["body_sha256"].upper()})
        variants.append({**example, "body_sha256": example["body_sha256"][:-1]})
    return variants


@pytest.mark.parametrize("name", NAMES)
def test_invalid_variants_rejected_by_both(name: str) -> None:
    validator = _validator(name)
    for example in validator.schema["examples"]:
        for variant in _mutations(name, example):
            if variant == example:
                continue
            assert not validator.is_valid(variant), variant
            assert not _model_accepts(name, variant), variant


@pytest.mark.parametrize("name", ["payment.process", "webhook.send"])
def test_models_produce_schema_valid_payloads(name: str) -> None:
    kind = TaskKind(name)
    envelope = build_envelope(
        kind=kind,
        message_id=str(uuid7()),
        payment_id=str(uuid7()),
        attempt=2,
        event_id=str(uuid7()) if name == "webhook.send" else None,
    )
    _validator(name).validate(json.loads(envelope.to_bytes()))
