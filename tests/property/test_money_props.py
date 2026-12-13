from __future__ import annotations

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.domain import jsonparse
from payments.domain.errors import ValidationFailed
from payments.domain.money import format_amount, parse_amount

pytestmark = pytest.mark.property

cents = st.integers(min_value=1, max_value=99_999_999_999_999)


@pytest.mark.case("VAL-01")
@given(cents)
def test_string_round_trip_is_exact(value: int) -> None:
    text = f"{value // 100}.{value % 100:02d}"
    assert format_amount(parse_amount(text)) == text


@pytest.mark.case("VAL-01")
@given(cents)
def test_json_number_round_trip_is_exact(value: int) -> None:
    text = f"{value // 100}.{value % 100:02d}"
    data = jsonparse.loads(('{"a": ' + text + "}").encode())
    assert isinstance(data, dict)
    assert format_amount(parse_amount(data["a"])) == text


@pytest.mark.case("VAL-02")
@given(
    st.decimals(
        allow_nan=False,
        allow_infinity=False,
        places=3,
        min_value=Decimal("-1e13"),
        max_value=Decimal("1e13"),
    )
)
def test_never_rounds(value: Decimal) -> None:
    try:
        result = parse_amount(value)
    except ValidationFailed:
        return
    assert result == value
    assert Decimal("0.01") <= result <= Decimal("999999999999.99")


@pytest.mark.case("VAL-04")
@given(st.text(max_size=30))
def test_arbitrary_strings_never_crash(text: str) -> None:
    try:
        result = parse_amount(text)
    except ValidationFailed as exc:
        assert exc.field == "amount"
    else:
        assert format_amount(result).startswith(text.split(".", maxsplit=1)[0])
