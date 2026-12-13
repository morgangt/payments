from __future__ import annotations

from decimal import Decimal

import pytest

from payments.domain import jsonparse
from payments.domain.constants import MAX_JSON_NESTING
from payments.domain.errors import InvalidJson
from payments.domain.jsonparse import BadNumber

pytestmark = pytest.mark.unit


def test_numbers_become_decimal_without_float() -> None:
    value = jsonparse.loads(b'{"a": 0.1, "b": 10, "c": -1.5e3, "d": 1E-2}')
    assert value == {
        "a": Decimal("0.1"),
        "b": Decimal(10),
        "c": Decimal("-1.5e3"),
        "d": Decimal("0.01"),
    }
    assert all(type(v) is Decimal for v in value.values())  # type: ignore[union-attr]


def test_plain_values_round_trip() -> None:
    assert jsonparse.loads(b'[true, false, null, "x", {"k": []}]') == [
        True,
        False,
        None,
        "x",
        {"k": []},
    ]


@pytest.mark.case("VAL-11")
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        (b'{"a": 1, "a": 2}', "duplicate_key"),
        (b'{"x": {"a": 1, "a": 1}}', "duplicate_key"),
        (b'[{"k": 1, "k": 1}]', "duplicate_key"),
        (b'{"a": NaN}', "non_finite_number"),
        (b'{"a": Infinity}', "non_finite_number"),
        (b'{"a": -Infinity}', "non_finite_number"),
        (b'{"a": "\xff"}', "invalid_utf8"),
        (b'{"a": "\xc3"}', "invalid_utf8"),
        (b'{"a": "\xed\xa0\x80"}', "invalid_utf8"),
        (b"\xef\xbb\xbf{}", "bom"),
        (b'{"a": ', "syntax"),
        (b"", "syntax"),
        (b"{'a': 1}", "syntax"),
        (b'{"a": 1,}', "syntax"),
        (b'{"a": 1} trailing', "syntax"),
    ],
)
def test_rejects_invalid_json(raw: bytes, reason: str) -> None:
    with pytest.raises(InvalidJson) as exc:
        jsonparse.loads(raw)
    assert exc.value.reason == reason


@pytest.mark.case("VAL-12")
@pytest.mark.parametrize(
    "raw",
    [
        b'{"a": "x\\u0000y"}',
        b'{"a\\u0000": 1}',
        b'["\\u0000"]',
        b'"\\u0000"',
        b'{"m": [[{"k": "\\u0000"}]]}',
    ],
)
def test_rejects_nul(raw: bytes) -> None:
    with pytest.raises(InvalidJson) as exc:
        jsonparse.loads(raw)
    assert exc.value.reason == "nul_character"


@pytest.mark.case("VAL-12")
@pytest.mark.parametrize(
    "raw",
    [
        b'{"a": "\\ud800"}',
        b'{"a": "\\udfff tail"}',
        b'{"\\ud83d": 1}',
        b'["ok", "\\ude00"]',
    ],
)
def test_rejects_lone_surrogates(raw: bytes) -> None:
    with pytest.raises(InvalidJson) as exc:
        jsonparse.loads(raw)
    assert exc.value.reason == "lone_surrogate"


def test_accepts_surrogate_pairs() -> None:
    assert jsonparse.loads(b'{"e": "\\ud83d\\ude00"}') == {"e": "\U0001f600"}


def test_nesting_limit_is_checked_before_recursion() -> None:
    allowed = b"[" * MAX_JSON_NESTING + b"]" * MAX_JSON_NESTING
    assert jsonparse.loads(allowed) is not None
    too_deep = b"[" * (MAX_JSON_NESTING + 1) + b"]" * (MAX_JSON_NESTING + 1)
    with pytest.raises(InvalidJson) as exc:
        jsonparse.loads(too_deep)
    assert exc.value.reason == "nesting_too_deep"
    # 16 KiB of brackets would blow the recursive decoder; the pre-scan stops it.
    with pytest.raises(InvalidJson):
        jsonparse.loads(b"[" * 16_000)


def test_brackets_inside_strings_do_not_count() -> None:
    text = '{"s": "' + "[{" * 100 + '\\"' + "}]" * 100 + '"}'
    assert jsonparse.loads(text.encode()) == {"s": "[{" * 100 + '"' + "}]" * 100}


@pytest.mark.case("VAL-14")
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        (b"1" * 10_000, "mantissa_too_long"),
        (b"1e999999999999999999999999999999", "exponent_too_large"),
        (b"1e7", "exponent_too_large"),
        (b"1e-7", "exponent_too_large"),
        (b"123456789012345678901", "mantissa_too_long"),
        (b"1234567890.12345678901", "mantissa_too_long"),
    ],
)
def test_oversized_numbers_are_marked_not_converted(raw: bytes, reason: str) -> None:
    assert jsonparse.loads(raw) == BadNumber(reason)


@pytest.mark.case("VAL-14")
def test_long_digit_string_never_reaches_int(monkeypatch: pytest.MonkeyPatch) -> None:
    # 10 000 digits is beyond sys.int_info.str_digits_check_threshold: int() would raise.
    result = jsonparse.loads(b'{"amount": ' + b"9" * 10_000 + b"}")
    assert result == {"amount": BadNumber("mantissa_too_long")}


@pytest.mark.parametrize("raw", [b"1e6", b"1e-6", b"1E+06", b"12345678901234567890", b"-0"])
def test_numbers_on_the_limit_are_accepted(raw: bytes) -> None:
    assert isinstance(jsonparse.loads(raw), Decimal)


def test_number_parser_rejects_non_grammar_text() -> None:
    assert jsonparse._parse_number("abc") == BadNumber("syntax")
