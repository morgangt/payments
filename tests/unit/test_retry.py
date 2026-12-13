from __future__ import annotations

import pytest

from payments.domain.retry import publish_backoff_seconds, stage_retry_delay

pytestmark = pytest.mark.unit


@pytest.mark.case("RET-01")
def test_stage_schedule_is_2_then_4_then_dlq() -> None:
    assert stage_retry_delay(1) == 2
    assert stage_retry_delay(2) == 4
    assert stage_retry_delay(3) is None
    assert stage_retry_delay(4) is None


def test_stage_attempt_must_be_positive() -> None:
    with pytest.raises(ValueError, match=r"^attempt starts at 1$"):
        stage_retry_delay(0)


@pytest.mark.case("OB-10")
@pytest.mark.parametrize(
    ("attempts", "expected"),
    [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16), (6, 32), (7, 60), (8, 60), (50, 60), (10**6, 60)],
)
def test_publish_backoff_is_capped(attempts: int, expected: int) -> None:
    assert publish_backoff_seconds(attempts, 0) == expected
    assert publish_backoff_seconds(attempts, 250) == expected + 0.25


@pytest.mark.case("OB-10")
@pytest.mark.parametrize(
    ("attempts", "jitter", "message"),
    [
        (0, 0, "publish_attempts starts at 1"),
        (1, -1, "jitter out of range"),
        (1, 251, "jitter out of range"),
    ],
)
def test_publish_backoff_rejects_bad_input(attempts: int, jitter: int, message: str) -> None:
    with pytest.raises(ValueError, match=f"^{message}$"):
        publish_backoff_seconds(attempts, jitter)
