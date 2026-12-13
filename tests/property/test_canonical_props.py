from __future__ import annotations

import json
import random
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from payments.domain import jsonparse
from payments.domain.canonical import normalize_metadata, request_hash
from payments.domain.money import format_amount, parse_amount

pytestmark = pytest.mark.property

keys = st.text(st.characters(codec="utf-8", exclude_characters="\x00"), max_size=8)
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(-(2**53) + 1, 2**53 - 1),
    st.text(st.characters(codec="utf-8", exclude_characters="\x00"), max_size=10),
)
json_values = st.recursive(
    scalars,
    lambda children: st.lists(children, max_size=3) | st.dictionaries(keys, children, max_size=3),
    max_leaves=10,
)
metadata = st.dictionaries(keys, json_values, max_size=4)
currencies = st.sampled_from(["RUB", "USD", "EUR"])
cents = st.integers(min_value=1, max_value=99_999_999_999_999)


def _depth(value: Any) -> int:
    if isinstance(value, dict):
        return 1 + max((_depth(v) for v in value.values()), default=0)
    if isinstance(value, list):
        return 1 + max((_depth(v) for v in value), default=0)
    return 0


def _shuffled(value: Any, rnd: random.Random) -> Any:
    if isinstance(value, dict):
        items = list(value.items())
        rnd.shuffle(items)
        return {k: _shuffled(v, rnd) for k, v in items}
    if isinstance(value, list):
        return [_shuffled(v, rnd) for v in value]
    return value


def _normalized(meta: dict[str, Any]) -> dict[str, Any]:
    return normalize_metadata(jsonparse.loads(json.dumps(meta).encode()))  # type: ignore[arg-type]


def _hash(amount: str, currency: str, desc: str, meta: dict[str, Any], url: str) -> bytes:
    return request_hash(
        amount=format_amount(parse_amount(amount)),
        currency=currency,
        description=desc,
        metadata=_normalized(meta),
        webhook_url=url,
    )


@pytest.mark.case("IDE-03")
@given(metadata, st.randoms(use_true_random=False), cents, currencies)
def test_key_order_and_amount_format_do_not_change_hash(
    meta: dict[str, Any], rnd: random.Random, value: int, currency: str
) -> None:
    assume(_depth(meta) <= 5)
    amount = f"{value // 100}.{value % 100:02d}"
    short = str(Decimal(amount).normalize()) if value % 100 else str(value // 100)
    assume("E" not in short)
    url = "https://example.com/h"
    original = _hash(amount, currency, "d", meta, url)
    assert _hash(short, currency, "d", _shuffled(meta, rnd), url) == original


@pytest.mark.case("IDE-04")
@given(
    metadata,
    st.integers(1, 99_999_999_999_998),
    currencies,
    st.text(max_size=20),
    st.text(max_size=20),
)
def test_any_business_change_changes_hash(
    meta: dict[str, Any], value: int, currency: str, desc: str, other_desc: str
) -> None:
    assume(_depth(meta) <= 5)
    assume("\x00" not in desc + other_desc)
    assume(not any("\ud800" <= c <= "\udfff" for c in desc + other_desc))
    amount = f"{value // 100}.{value % 100:02d}"
    url = "https://example.com/h"
    base = _hash(amount, currency, desc, meta, url)
    other_currency = {"RUB": "USD", "USD": "EUR", "EUR": "RUB"}[currency]
    assert _hash(amount, other_currency, desc, meta, url) != base
    assert _hash(amount, currency, desc, meta, url + "x") != base
    other_amount = f"{(value + 1) // 100}.{(value + 1) % 100:02d}"
    assert _hash(other_amount, currency, desc, meta, url) != base
    if other_desc != desc:
        assert _hash(amount, currency, other_desc, meta, url) != base


@pytest.mark.case("IDE-04")
@given(st.lists(st.integers(0, 100), min_size=2, max_size=6, unique=True))
def test_array_order_matters(items: list[int]) -> None:
    reordered = list(reversed(items))
    a = _hash("1.00", "RUB", "", {"items": items}, "https://e.com/h")
    b = _hash("1.00", "RUB", "", {"items": reordered}, "https://e.com/h")
    assert a != b


@given(metadata)
def test_normalization_is_idempotent(meta: dict[str, Any]) -> None:
    assume(_depth(meta) <= 5)
    once = _normalized(meta)
    assert _normalized(once) == once
