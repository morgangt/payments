"""Strict JSON parser for untrusted input.

Guarantees (spec §3.1, §3.2):

* UTF-8 only, no BOM, invalid byte sequences rejected;
* duplicate object keys rejected at any depth;
* ``NaN``/``Infinity`` rejected;
* U+0000 and lone surrogates rejected in keys and values;
* nesting depth bounded *before* the recursive decoder runs;
* numbers never pass through ``float``: the textual length of mantissa and exponent is
  checked first, then the value becomes :class:`~decimal.Decimal`. Out-of-limit numbers are
  not an error of the JSON syntax, they are represented by :class:`BadNumber` and rejected
  later by field validation (422), so a 10 000-digit number never reaches ``int()``.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Final

from payments.domain.constants import (
    MAX_JSON_NESTING,
    MAX_NUMBER_EXPONENT,
    MAX_NUMBER_MANTISSA_DIGITS,
)
from payments.domain.errors import InvalidJson

type JsonValue = dict[str, JsonValue] | list[JsonValue] | str | Decimal | BadNumber | bool | None

_NUMBER_RE: Final = re.compile(
    r"-?(?P<int>[0-9]+)(?:\.(?P<frac>[0-9]+))?(?:[eE](?P<exp>[+-]?[0-9]+))?"
)
_UTF8_BOM: Final = b"\xef\xbb\xbf"
# One extra digit of room so that the exponent text is never longer than needed to compare.
_MAX_EXPONENT_TEXT: Final = len(str(MAX_NUMBER_EXPONENT)) + 1


@dataclass(frozen=True, slots=True)
class BadNumber:
    """A syntactically valid JSON number that exceeds the accepted mantissa/exponent size."""

    reason: str


def _parse_number(text: str) -> Decimal | BadNumber:
    match = _NUMBER_RE.fullmatch(text)
    if match is None:
        return BadNumber("syntax")
    digits = len(match["int"]) + len(match["frac"] or "")
    if digits > MAX_NUMBER_MANTISSA_DIGITS:
        return BadNumber("mantissa_too_long")
    exp_text = match["exp"]
    if exp_text is not None:
        unsigned = exp_text.lstrip("+-").lstrip("0") or "0"
        if len(unsigned) > _MAX_EXPONENT_TEXT or int(unsigned) > MAX_NUMBER_EXPONENT:
            return BadNumber("exponent_too_large")
    return Decimal(text)


def _reject_constant(name: str) -> None:
    raise InvalidJson("non_finite_number")


def _check_string(value: str) -> None:
    if "\x00" in value:
        raise InvalidJson("nul_character")
    for char in value:
        if "\ud800" <= char <= "\udfff":
            raise InvalidJson("lone_surrogate")


def _object_hook(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    result: dict[str, JsonValue] = {}
    for key, value in pairs:
        if key in result:
            raise InvalidJson("duplicate_key")
        result[key] = value
    return result


def _check_nesting(text: str) -> None:
    """Linear scan of bracket depth outside of strings, before recursive decoding."""
    depth = 0
    in_string = False
    escaped = False
    for char in text:
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char in "[{":
            depth += 1
            if depth > MAX_JSON_NESTING:
                raise InvalidJson("nesting_too_deep")
        elif char in "]}":
            depth -= 1


def _check_strings(value: JsonValue) -> None:
    """Iterative walk over every key and string value (no recursion on untrusted depth)."""
    stack: list[JsonValue] = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            _check_string(item)
        elif isinstance(item, dict):
            for key, child in item.items():
                _check_string(key)
                stack.append(child)
        elif isinstance(item, list):
            stack.extend(item)


def loads(raw: bytes) -> JsonValue:
    """Parse untrusted bytes. Raises :class:`InvalidJson` with a safe reason code."""
    if raw.startswith(_UTF8_BOM):
        raise InvalidJson("bom")
    try:
        text = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        raise InvalidJson("invalid_utf8") from None
    _check_nesting(text)
    try:
        value: JsonValue = json.loads(
            text,
            object_pairs_hook=_object_hook,
            parse_float=_parse_number,
            parse_int=_parse_number,
            parse_constant=_reject_constant,
        )
    except json.JSONDecodeError:
        raise InvalidJson("syntax") from None
    _check_strings(value)
    return value
