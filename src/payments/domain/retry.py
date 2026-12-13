"""Retry schedules: stage attempts (2 s, 4 s, DLQ) and the publisher transport backoff."""

from __future__ import annotations

from payments.domain.constants import (
    MAX_ATTEMPTS,
    PUBLISH_BACKOFF_CAP_SECONDS,
    PUBLISH_BACKOFF_JITTER_MS,
    PUBLISH_BACKOFF_MAX_EXPONENT,
    RETRY_BASE_SECONDS,
)


def stage_retry_delay(attempt: int) -> int | None:
    """Delay before attempt ``attempt + 1`` of a stage, or ``None`` when the budget is spent.

    Attempt 1 failed → next in 2 s, attempt 2 failed → next in 4 s, attempt 3 failed → DLQ.
    """
    if attempt < 1:
        raise ValueError("attempt starts at 1")
    if attempt >= MAX_ATTEMPTS:
        return None
    return int(RETRY_BASE_SECONDS**attempt)


def publish_backoff_seconds(publish_attempts: int, jitter_ms: int) -> float:
    """``min(60, 2^min(n−1, 6))`` seconds plus 0–250 ms of jitter (spec §5.3 step 5).

    Transport failures never consume the business attempts of a stage.
    """
    if publish_attempts < 1:
        raise ValueError("publish_attempts starts at 1")
    if not 0 <= jitter_ms <= PUBLISH_BACKOFF_JITTER_MS:
        raise ValueError("jitter out of range")
    exponent = min(publish_attempts - 1, PUBLISH_BACKOFF_MAX_EXPONENT)
    base: int = min(PUBLISH_BACKOFF_CAP_SECONDS, 2**exponent)
    return float(base) + jitter_ms / 1000
