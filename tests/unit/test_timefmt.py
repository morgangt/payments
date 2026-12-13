from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from payments.domain.timefmt import format_optional, format_timestamp

pytestmark = pytest.mark.unit


@pytest.mark.case("API-13")
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC), "2026-12-11T12:00:00.000000Z"),
        (datetime(2026, 12, 11, 12, 0, 3, 200000, tzinfo=UTC), "2026-12-11T12:00:03.200000Z"),
        (datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=UTC), "2026-01-02T03:04:05.000006Z"),
        (
            datetime(2026, 12, 11, 15, 0, 0, tzinfo=timezone(timedelta(hours=3))),
            "2026-12-11T12:00:00.000000Z",
        ),
    ],
)
def test_six_fraction_digits_and_z(value: datetime, expected: str) -> None:
    assert format_timestamp(value) == expected
    assert format_optional(value) == expected


def test_none_and_naive() -> None:
    assert format_optional(None) is None
    with pytest.raises(ValueError, match="naive"):
        format_timestamp(datetime(2026, 1, 1))  # noqa: DTZ001
