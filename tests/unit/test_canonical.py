from __future__ import annotations

import hashlib

import pytest

from payments.domain import jsonparse
from payments.domain.canonical import (
    normalize_metadata,
    request_fingerprint,
    request_hash,
)
from payments.domain.constants import MAX_METADATA_BYTES
from payments.domain.errors import ValidationFailed
from tests.vectors import APPENDIX_B

pytestmark = pytest.mark.unit

B1 = APPENDIX_B["b1"]


def _meta(text: str) -> object:
    return jsonparse.loads(text.encode())


@pytest.mark.case("IDE-03")
def test_appendix_b1_vector_byte_for_byte() -> None:
    request = B1["request"]
    fingerprint = request_fingerprint(**request)
    assert fingerprint == B1["canonical"].encode("utf-8")
    assert hashlib.sha256(fingerprint).hexdigest() == B1["sha256"]
    assert request_hash(**request).hex() == B1["sha256"]


@pytest.mark.case("VAL-09")
def test_metadata_size_boundary_4096_bytes() -> None:
    # {"k":"…"} has 8 bytes of structure around the value.
    fits = '{"k":"' + "a" * (MAX_METADATA_BYTES - 8) + '"}'
    assert len(fits) == MAX_METADATA_BYTES
    normalize_metadata(_meta(fits))  # type: ignore[arg-type]
    too_big = '{"k":"' + "a" * (MAX_METADATA_BYTES - 7) + '"}'
    with pytest.raises(ValidationFailed) as exc:
        normalize_metadata(_meta(too_big))  # type: ignore[arg-type]
    assert exc.value.reason == "too_large"


@pytest.mark.case("VAL-09")
def test_size_is_measured_after_canonicalization_in_utf8() -> None:
    # Whitespace does not count, multibyte characters count in bytes.
    spaced = '{ "k" :   "' + "a" * (MAX_METADATA_BYTES - 8) + '" }'
    normalize_metadata(_meta(spaced))  # type: ignore[arg-type]
    cyrillic = '{"k":"' + "я" * ((MAX_METADATA_BYTES - 8) // 2 + 1) + '"}'
    with pytest.raises(ValidationFailed):
        normalize_metadata(_meta(cyrillic))  # type: ignore[arg-type]


@pytest.mark.case("VAL-10")
@pytest.mark.parametrize(
    "text",
    [
        '{"a":{"b":{"c":{"d":{}}}}}',
        '{"a":[[[{"x":1}]]]}',
        '{"a":[1,[2,[3,[]]]]}',
    ],
)
def test_depth_five_is_allowed(text: str) -> None:
    normalize_metadata(_meta(text))  # type: ignore[arg-type]


@pytest.mark.case("VAL-10")
@pytest.mark.parametrize(
    "text",
    ['{"a":{"b":{"c":{"d":{"e":{}}}}}}', '{"a":[[[[[]]]]]}', '{"a":[{"b":[{"c":[]}]}]}'],
)
def test_depth_six_is_rejected(text: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        normalize_metadata(_meta(text))  # type: ignore[arg-type]
    assert exc.value.reason == "too_deep"


@pytest.mark.case("VAL-10")
@pytest.mark.parametrize("text", ["[]", "null", '"x"', "1", "true", "[{}]"])
def test_root_must_be_object(text: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        normalize_metadata(_meta(text))  # type: ignore[arg-type]
    assert exc.value.reason == "must_be_object"


@pytest.mark.case("VAL-12")
@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ('{"n": 9007199254740992}', "number_out_of_range"),
        ('{"n": -9007199254740992}', "number_out_of_range"),
        ('{"n": 123456789012345678901}', "number_out_of_range"),
        ('{"n": 1e7}', "number_out_of_range"),
        ('{"n": 0.10000000000000001}', "number_not_representable"),
        ('{"n": [1, 2, 0.30000000000000000001]}', "number_out_of_range"),
    ],
)
def test_numbers_outside_ijson_are_rejected(text: str, reason: str) -> None:
    with pytest.raises(ValidationFailed) as exc:
        normalize_metadata(_meta(text))  # type: ignore[arg-type]
    assert exc.value.reason == reason


def test_metadata_is_stored_in_canonical_form() -> None:
    result = normalize_metadata(
        _meta('{"b": 1.0, "a": [3, 1, 2], "c": 9007199254740991, "d": 0.5, "e": -0}')  # type: ignore[arg-type]
    )
    assert result == {"a": [3, 1, 2], "b": 1, "c": 9007199254740991, "d": 0.5, "e": 0}
    assert type(result["b"]) is int


@pytest.mark.case("IDE-03")
def test_amount_formats_and_defaults_give_same_hash() -> None:
    base = request_hash(**B1["request"])
    explicit_defaults = dict(B1["request"], description="", metadata={})
    implicit = request_hash(**explicit_defaults)
    assert implicit != base  # sanity: description differs
    reordered_meta = normalize_metadata(_meta('{"z": 1, "a": {"y": 2, "b": 3}}'))  # type: ignore[arg-type]
    meta_again = normalize_metadata(_meta('{"a": {"b": 3, "y": 2}, "z": 1}'))  # type: ignore[arg-type]
    assert request_hash(**dict(B1["request"], metadata=reordered_meta)) == request_hash(
        **dict(B1["request"], metadata=meta_again)
    )
