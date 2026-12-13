from __future__ import annotations

from decimal import Decimal

import pytest

from payments.domain import jsonparse
from payments.domain.errors import ValidationFailed
from payments.domain.money import format_amount, parse_amount

pytestmark = pytest.mark.unit


def _from_json(text: str) -> object:
    data = jsonparse.loads(('{"amount": ' + text + "}").encode())
    assert isinstance(data, dict)
    return data["amount"]


@pytest.mark.case("VAL-01")
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0.01", "0.01"),
        ("999999999999.99", "999999999999.99"),
        ("1500", "1500.00"),
        ("1500.0", "1500.00"),
        ("1500.00", "1500.00"),
        ("0.1", "0.10"),
        ("10.5", "10.50"),
    ],
)
def test_valid_strings(raw: str, expected: str) -> None:
    assert format_amount(parse_amount(raw)) == expected


@pytest.mark.case("VAL-02")
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        ("0", "out_of_range"),
        ("0.00", "out_of_range"),
        ("1000000000000", "invalid_format"),
        ("1000000000000.00", "invalid_format"),
        ("0.001", "invalid_format"),
        ("1.005", "invalid_format"),
    ],
)
def test_invalid_string_amounts(raw: str, reason: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(raw)
    assert exc.value.field == "amount"
    assert exc.value.reason == reason


@pytest.mark.case("VAL-02")
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        ("0", "out_of_range"),
        ("-1", "out_of_range"),
        ("-0.01", "out_of_range"),
        ("1000000000000", "out_of_range"),
        ("999999999999.991", "out_of_range"),
        ("999999999999.981", "too_many_decimal_places"),
        ("10.001", "too_many_decimal_places"),
        ("0.005", "out_of_range"),
    ],
)
def test_invalid_number_amounts_are_never_rounded(raw: str, reason: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(_from_json(raw))
    assert exc.value.reason == reason


@pytest.mark.case("VAL-03")
@pytest.mark.parametrize(
    ("raw", "expected"),
    [("0.29", "0.29"), ("1.00", "1.00"), ("1e1", "10.00"), ("1.000", "1.00"), ("2E+2", "200.00")],
)
def test_json_numbers_exactly_in_cents(raw: str, expected: str) -> None:
    assert format_amount(parse_amount(_from_json(raw))) == expected


@pytest.mark.case("VAL-03")
def test_json_number_below_a_cent_is_rejected() -> None:
    with pytest.raises(ValidationFailed):
        parse_amount(_from_json("1e-3"))


@pytest.mark.case("VAL-03")
def test_float_0_29_would_be_imprecise_but_decimal_is_exact() -> None:
    # The float 0.29 is 0.28999999999999998002; the parser never builds it.
    assert Decimal(0.29) != Decimal("0.29")  # noqa: RUF032
    assert parse_amount(_from_json("0.29")) == Decimal("0.29")


@pytest.mark.case("VAL-04")
@pytest.mark.parametrize(
    "raw",
    [
        " 1.00",
        "1.00 ",
        "1 000",
        "+1.00",
        "-1.00",
        "01.00",
        "00",
        "1e2",
        "1E2",
        "1.",
        ".5",
        "1,00",
        "١٢",
        "1.0.0",
        "",
        "NaN",
        "Infinity",
        "0x10",
        "1_000",
    ],
)
def test_string_formats_rejected(raw: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(raw)
    assert exc.value.reason == "invalid_format"


@pytest.mark.case("VAL-05")
@pytest.mark.parametrize("value", [True, False, None, [], {}, ["1"], {"v": "1"}, 1.5, 0.29])
def test_no_implicit_type_coercion(value: object) -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(value)
    assert exc.value.reason == "invalid_type"


@pytest.mark.case("VAL-05")
@pytest.mark.parametrize("raw", ["true", "false", "null", "[]", "{}", '["1.00"]'])
def test_no_coercion_from_json(raw: str) -> None:
    with pytest.raises(ValidationFailed):
        parse_amount(_from_json(raw))


@pytest.mark.case("VAL-14")
def test_bad_number_marker_is_rejected() -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(_from_json("9" * 10_000))
    assert exc.value.reason == "out_of_range"
    with pytest.raises(ValidationFailed):
        parse_amount(_from_json("1e99999999"))


def test_python_int_is_accepted_for_internal_callers() -> None:
    assert parse_amount(15) == Decimal("15.00")


@pytest.mark.parametrize("raw", ["NaN", "Infinity", "-Infinity", "sNaN"])
def test_non_finite_decimal_is_rejected(raw: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        parse_amount(Decimal(raw))
    assert exc.value.reason == "out_of_range"
