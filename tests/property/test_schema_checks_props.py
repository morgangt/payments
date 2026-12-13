"""The payment state invariants of the domain agree with the CHECK constraints of 0001.

``validate_state`` is the in-memory mirror of Appendix D. If it accepted a state that the
database rejects, a transition would fail only at COMMIT; if the database accepted a state
the domain calls impossible, a bug could persist it. The CHECKs are taken from the parsed
migration SQL and evaluated with SQL three-valued logic over the whole state space.
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import product

import pytest
from pglast import ast

from payments.domain.constants import FailureCode, PaymentStatus, WebhookStatus
from payments.domain.errors import InvalidTransition
from payments.domain.transitions import PaymentState, validate_state
from tests.migration_support import (
    Unsupported,
    Value,
    build_schema,
    column_refs,
    evaluate,
    expression,
    offline_upgrade_sql,
    statements,
)

pytestmark = pytest.mark.property

STATE_COLUMNS = frozenset(
    {
        "status",
        "failure_code",
        "process_attempts",
        "webhook_status",
        "webhook_attempts",
        "processed_at",
        "event_id",
        "next_attempt_at",
        "delivered_at",
    }
)
# A non-null marker is all the constraints look at for these columns.
_SET = "set"

_CHECKS = build_schema(statements(offline_upgrade_sql())).tables["payments"].checks
STATE_CHECKS: dict[str, ast.Node] = {
    name: node for name, node in _CHECKS.items() if column_refs(node) <= STATE_COLUMNS
}

ATTEMPTS = range(-1, 5)


def all_states() -> Iterator[PaymentState]:
    """Every combination of the state fields, valid or not (about 13 000 states)."""
    for values in product(
        PaymentStatus,
        (None, *FailureCode),
        ATTEMPTS,
        WebhookStatus,
        ATTEMPTS,
        (False, True),
        (False, True),
        (False, True),
    ):
        yield PaymentState(*values)


def _row(state: PaymentState) -> dict[str, Value]:
    return {
        "status": state.status.value,
        "failure_code": state.failure_code.value if state.failure_code else None,
        "process_attempts": state.process_attempts,
        "webhook_status": state.webhook_status.value,
        "webhook_attempts": state.webhook_attempts,
        "processed_at": _SET if state.has_event else None,
        "event_id": _SET if state.has_event else None,
        "next_attempt_at": _SET if state.has_schedule else None,
        "delivered_at": _SET if state.is_delivered else None,
    }


def _violated(row: dict[str, Value]) -> list[str]:
    """Names of CHECKs that reject the row (NULL passes a CHECK, only FALSE fails)."""
    return [name for name, node in STATE_CHECKS.items() if evaluate(node, row) is False]


def _domain_accepts(state: PaymentState) -> bool:
    try:
        validate_state(state)
    except InvalidTransition:
        return False
    return True


def test_every_state_constraint_is_covered() -> None:
    assert set(STATE_CHECKS) == {
        "ck_status",
        "ck_failure_code",
        "ck_failure_only_failed",
        "ck_process_attempts",
        "ck_pending_attempts",
        "ck_final_attempts",
        "ck_final_fields",
        "ck_webhook_status",
        "ck_webhook_not_ready",
        "ck_webhook_attempts",
        "ck_webhook_scheduled",
        "ck_webhook_retry",
        "ck_webhook_dead",
        "ck_webhook_delivered",
        "ck_next_attempt",
        "ck_delivered_at",
    }


def test_domain_and_database_agree_on_payment_states() -> None:
    """Exhaustive: the state space is small enough to check every point, not a sample."""
    accepted_by_both = 0
    for state in all_states():
        violated = _violated(_row(state))
        if _domain_accepts(state):
            assert violated == [], (state, violated)
            accepted_by_both += 1
        elif not violated:
            # The only rule the domain adds: no delivery attempts before the result exists.
            assert state.webhook_status is WebhookStatus.NOT_READY, state
            assert state.webhook_attempts != 0, state
    assert accepted_by_both > 0


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"status": "refunded"}, "ck_status"),
        ({"process_attempts": 3}, "ck_pending_attempts"),
        ({"failure_code": "declined"}, "ck_failure_only_failed"),
        ({"event_id": _SET}, "ck_final_fields"),
        ({"webhook_status": "scheduled", "next_attempt_at": _SET}, "ck_webhook_not_ready"),
        ({"webhook_attempts": 4}, "ck_webhook_attempts"),
        ({"delivered_at": _SET}, "ck_delivered_at"),
        ({"next_attempt_at": _SET}, "ck_next_attempt"),
    ],
)
def test_single_violation_from_a_fresh_payment(changes: dict[str, Value], constraint: str) -> None:
    row = _row(PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, False))
    assert _violated(row) == []
    assert constraint in _violated({**row, **changes})


def test_null_passes_a_check_but_false_fails() -> None:
    row: dict[str, Value] = {"failure_code": None, "process_attempts": None}
    assert evaluate(expression("failure_code IN ('declined')"), row) is None
    assert evaluate(expression("failure_code IS NULL OR failure_code IN ('x')"), row) is True
    assert evaluate(expression("process_attempts BETWEEN 0 AND 3"), row) is None
    assert evaluate(expression("NOT (process_attempts = 1)"), row) is None
    assert evaluate(expression("process_attempts = 1 AND false"), row) is False
    assert evaluate(expression("process_attempts NOT IN (1)"), {"process_attempts": 2}) is True


@pytest.mark.parametrize(
    "sql",
    ["octet_length(x) = 32", "x ~ '^a$'", "x::uuid = y", "x LIKE '%.dead'", "x IN (1, NULL)"],
)
def test_evaluator_refuses_what_it_does_not_model(sql: str) -> None:
    row: dict[str, Value] = {"x": 1, "y": "a"}
    with pytest.raises(Unsupported):
        evaluate(expression(sql), row)
