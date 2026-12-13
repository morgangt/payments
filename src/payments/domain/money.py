"""Money parsing: exact decimal amounts, never through ``float`` and never rounded."""

from __future__ import annotations

import re
from decimal import Context, Decimal, InvalidOperation
from typing import Final

from payments.domain.constants import AMOUNT_MAX, AMOUNT_MIN
from payments.domain.errors import ValidationFailed
from payments.domain.jsonparse import BadNumber

# No sign, no spaces, no leading zeros, 0-2 fraction digits, at most 12 integer digits.
_AMOUNT_RE: Final = re.compile(r"(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,2})?")
_CENT: Final = Decimal("0.01")
# Inputs are bounded (≤ 20 mantissa digits, |exp| ≤ 6), so 40 digits are exact.
_EXACT: Final = Context(prec=40, traps=[InvalidOperation])
_FIELD: Final = "amount"


def parse_amount(value: object) -> Decimal:
    """Return the amount quantized to cents or raise :class:`ValidationFailed`.

    Accepts a decimal string in the preferred format or a JSON number that is exactly
    representable in whole cents. Booleans, floats, ``None`` and containers are rejected:
    there is no implicit type coercion.
    """
    if isinstance(value, str):
        if _AMOUNT_RE.fullmatch(value) is None:
            raise ValidationFailed(_FIELD, "invalid_format")
        amount = Decimal(value)
    elif isinstance(value, BadNumber):
        raise ValidationFailed(_FIELD, "out_of_range")
    elif isinstance(value, Decimal):
        amount = value
    elif isinstance(value, int) and not isinstance(value, bool):
        amount = Decimal(value)
    else:
        raise ValidationFailed(_FIELD, "invalid_type")
    return _check(amount)


def _check(amount: Decimal) -> Decimal:
    if not amount.is_finite():
        raise ValidationFailed(_FIELD, "out_of_range")
    if amount < AMOUNT_MIN or amount > AMOUNT_MAX:
        raise ValidationFailed(_FIELD, "out_of_range")
    cents = amount.quantize(_CENT, context=_EXACT)
    if cents != amount:
        raise ValidationFailed(_FIELD, "too_many_decimal_places")
    return cents


def format_amount(amount: Decimal) -> str:
    """Canonical string with exactly two fraction digits: ``Decimal('1500') -> '1500.00'``."""
    return str(amount.quantize(_CENT, context=_EXACT))
