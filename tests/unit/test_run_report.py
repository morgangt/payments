from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.tools import run_report
from payments.tools.run_report import (
    E2E_SUMMARY,
    REPORTS,
    SUMMARY_JSON,
    SUMMARY_MD,
    UNKNOWN,
    build,
    check_e2e_summary,
    e2e_section,
    list_artifacts,
    parse_images,
    render_markdown,
    restore_images,
    write,
)

pytestmark = pytest.mark.unit

SHA = "0123456789abcdef0123456789abcdef01234567"
ID_A = "sha256:" + "a" * 64
ID_B = "sha256:" + "b" * 64
DIGEST = "sha256:" + "c" * 64
FINISHED = "2026-12-13T12:00:00+00:00"
# Values the E2E suite must never put into its summary (spec §7.3): each one alone in a field.
PAYMENT_ID = "3f2b8c9e-1d4a-4b6f-9c8e-7a5d3e2f1b0c"
URL = "http://webhook-mock:8080/hooks/payments?token=abc"
SENSITIVE: dict[str, object] = {
    "payment_id": PAYMENT_ID,
    "url": URL,
    "short_url": "https://example.com",
    "api_key": "pk_live_9f8e7d6c5b4a39281706f5e4d3c2b1a0",
    "card": "4111 1111 1111 1111",
    "card_digits": "4111111111111111",
    "card_number": 4111111111111111,
    "email": "client@example.com",
    "description": "Order 42 for Ivan Petrov",
    "dsn": "postgresql://payments:pw@postgres:5432/payments",
    "states": "succeeded/delivered: 3, pending/pending: 47",
    "bearer": "Bearer abcdef",
    "signature": "t=1700000000,v1=5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd",
}
GOOD_E2E: dict[str, Any] = {
    "project": "e2e-1a2b3c4d",
    "mode": "qa",
    "started_at": "2026-12-13T11:00:00+00:00",
    "finished_at": "2026-12-13T11:05:00Z",
    "host": {"cpus": 2, "machine": "x86_64"},
    "scenarios": {
        "cold_start": {"case": "OPS-01", "seconds": 42.5, "outcome": "passed"},
        "load_sanity": {
            "case": "OPS-12",
            "payments": 50,
            "settled": True,
            "dlq_messages": None,
            "outcomes": {"failed/declined": 5, "succeeded": 45},
            "created_to_delivered": {"count": 50, "p50_seconds": 1.2, "p95_seconds": 3.4},
            "cases": ["OPS-12", "QA-06"],
        },
    },
}


def _strings(value: object) -> Iterator[str]:
    """Every string in a JSON value, keys included."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield str(key)
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


# --- image versions -------------------------------------------------------------------------


@pytest.mark.parametrize("value", [None, "", "  \n\t "])
def test_images_are_unknown_without_entries(value: str | None) -> None:
    assert parse_images(value) == {"status": UNKNOWN, "entries": [], "rejected": 0}


def test_images_are_recorded_with_their_ids() -> None:
    value = (
        f"payments-qa:ci={ID_A}\n"
        f"  postgres:17.12-trixie@{DIGEST}={ID_B} "
        "registry.example.com:5000/team/payments-runtime:1.2.3= "
        f"rabbitmq@{DIGEST} ghcr.io/org/mock={ID_A} sha256-tag:{'a' * 128}={ID_B}"
    )
    assert parse_images(value) == {
        "status": "recorded",
        "entries": [
            {"reference": "payments-qa:ci", "id": ID_A},
            {"reference": f"postgres:17.12-trixie@{DIGEST}", "id": ID_B},
            {"reference": "registry.example.com:5000/team/payments-runtime:1.2.3", "id": UNKNOWN},
            {"reference": f"rabbitmq@{DIGEST}", "id": UNKNOWN},
            {"reference": "ghcr.io/org/mock", "id": ID_A},
            {"reference": f"sha256-tag:{'a' * 128}", "id": ID_B},
        ],
        "rejected": 0,
    }


@pytest.mark.parametrize(
    "token",
    [
        "Payments-QA:ci",  # uppercase repository
        "payments-qa:ci=sha256:abc",  # short ID
        f"payments-qa:ci=SHA256:{'a' * 64}",
        f"payments-qa:ci={ID_A}={ID_B}",
        "payments-qa:-tag",
        f"payments-qa@sha256:{'c' * 63}",
        "API_KEY=s3cr3t",
        "postgresql://user:pw@db/payments",
        "=" + ID_A,
        "x" * 256,  # longer than a reference may be
        f"{'a' * 253}:ci",
    ],
)
def test_malformed_image_entries_are_counted_never_copied(token: str) -> None:
    images = parse_images(f"payments-qa:ci={ID_A} {token}")
    assert images["status"] == "invalid"
    assert images["rejected"] == 1
    assert images["entries"] == [{"reference": "payments-qa:ci", "id": ID_A}]
    assert token not in json.dumps(images)


def test_images_are_limited() -> None:
    images = parse_images(" ".join(f"image-{n}={ID_A}" for n in range(70)))
    assert (images["status"], len(images["entries"]), images["rejected"]) == ("invalid", 64, 6)


def test_restore_images_round_trip() -> None:
    images = parse_images(f"payments-qa:ci={ID_A} payments-mock:ci bad!")
    assert restore_images(json.loads(json.dumps(images))) == images
    assert restore_images(None) == parse_images(None)


@pytest.mark.parametrize(
    "record",
    [
        "payments-qa:ci",
        [],
        {"entries": "x", "rejected": 0},
        {"entries": [{"reference": "a", "id": ID_A}] * 65, "rejected": 0},
        {"entries": ["a"], "rejected": 0},
        {"entries": [{"reference": "a", "id": ID_A, "extra": "s3cr3t"}], "rejected": 0},
        {"entries": [{"reference": "s3cr3t value", "id": ID_A}], "rejected": 0},
        {"entries": [{"reference": "a", "id": 5}], "rejected": 0},
        {"entries": [{"reference": 5, "id": ID_A}], "rejected": 0},
        {"entries": [], "rejected": True},
        {"entries": [], "rejected": -1},
        {"entries": []},
    ],
)
def test_a_damaged_image_record_is_invalid(record: object) -> None:
    assert restore_images(record) == {"status": "invalid", "entries": [], "rejected": 1}


# --- the E2E summary ------------------------------------------------------------------------


def test_a_good_e2e_summary_is_kept_as_is() -> None:
    assert check_e2e_summary(GOOD_E2E) == (GOOD_E2E, [])
    assert check_e2e_summary({}) == ({}, [])
    for project in ("", "e2e-0a1b2c3d-restart"):
        data = {"project": project, "mode": "host", "host": {"machine": "aarch64"}}
        assert check_e2e_summary(data) == (data, [])


@pytest.mark.parametrize(("field", "value"), SENSITIVE.items())
def test_sensitive_values_are_rejected_by_path_never_by_value(field: str, value: object) -> None:
    data = {"scenarios": {"load_sanity": {"case": "OPS-12", field: value}}}
    kept, problems = check_e2e_summary(data)
    assert kept == {"scenarios": {"load_sanity": {"case": "OPS-12"}}}
    assert len(problems) == 1
    assert problems[0].startswith(f"$.scenarios.load_sanity.{field}: ")
    assert str(value) not in json.dumps([kept, problems])


@pytest.mark.parametrize("value", SENSITIVE.values())
def test_sensitive_values_are_rejected_anywhere(value: object) -> None:
    data = {
        "project": value,
        "mode": value,
        "started_at": value,
        "host": {"cpus": value, "machine": value},
        "scenarios": {
            "a": {"nested": {"deeper": value}, "list": [1, value, "OPS-01"]},
            "b": {"outcomes": {"failed": 1, "pending": value}},
        },
    }
    kept, problems = check_e2e_summary(data)
    assert kept == {
        "host": {},
        "scenarios": {
            "a": {"nested": {}, "list": [1, "OPS-01"]},
            "b": {"outcomes": {"failed": 1}},
        },
    }
    assert sorted(p.split(":")[0] for p in problems) == [
        "$.host.cpus",
        "$.host.machine",
        "$.mode",
        "$.project",
        "$.scenarios.a.list[1]",
        "$.scenarios.a.nested.deeper",
        "$.scenarios.b.outcomes.pending",
        "$.started_at",
    ]
    assert str(value) not in json.dumps([kept, problems])


@pytest.mark.parametrize(
    "key",
    [
        "3f2b8c9e-1d4a-4b6f-9c8e-7a5d3e2f1b0c",
        "client@example.com",
        "Payment",
        "has space",
        "x" * 65,
        "http://h/x",
    ],
)
def test_field_names_that_are_not_allowed_are_replaced_with_their_position(key: str) -> None:
    data = {
        "scenarios": {
            key: {"case": "OPS-01"},
            "ok": {"case": "OPS-01", key: 1},
        },
        key: 1,
        "host": {"cpus": 1, key: 1},
    }
    kept, problems = check_e2e_summary(data)
    assert kept == {"host": {"cpus": 1}, "scenarios": {"ok": {"case": "OPS-01"}}}
    assert problems == [
        "$.<field 2>: field is not allowed",
        "$.host.<field 2>: field is not allowed",
        "$.scenarios.<field 1>: name is not allowed",
        "$.scenarios.ok.<field 2>: field name is not allowed",
    ]
    assert key not in json.dumps([kept, problems])


def test_non_string_keys_are_refused() -> None:
    kept, problems = check_e2e_summary({"scenarios": {1: {}, "a": {2: 3}}})
    assert kept == {"scenarios": {"a": {}}}
    assert problems == [
        "$.scenarios.<field 1>: name is not allowed",
        "$.scenarios.a.<field 1>: field name is not allowed",
    ]


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (10**9, "number out of range"),
        (-(10**9), "number out of range"),
        (4111111111111111, "number out of range"),
        (10**9 - 1, None),
        (1e6, "number out of range or too precise"),
        (4111111111.111111, "number out of range or too precise"),
        (411.1111111, "number out of range or too precise"),
        (999999.999, None),
        (1.234, None),
        (float("nan"), "number out of range or too precise"),
        (float("inf"), "number out of range or too precise"),
        ("Text", "text is not allowed, only case IDs and status words"),
        ("ops-12", "text is not allowed, only case IDs and status words"),
        ("OPS-123", "text is not allowed, only case IDs and status words"),
        ("OPS-\uff11\uff12", "text is not allowed, only case IDs and status words"),  # fullwidth
        ("OPS-\u0661\u0662", "text is not allowed, only case IDs and status words"),  # Arabic
        ("a" * 33, "text is not allowed, only case IDs and status words"),
        (
            "words",
            "text is not allowed, only case IDs and status words",
        ),  # a lowercase word, but not a status
        ("user_at_example_com", "text is not allowed, only case IDs and status words"),
        ("a1111111111111111111111111111111", "text is not allowed, only case IDs and status words"),
        (
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "text is not allowed, only case IDs and status words",
        ),
        ("failed/declined", None),
        ("pending/not_ready", None),
        ("passed", None),
        ("failed/declined/failed", "text is not allowed, only case IDs and status words"),
        ("", "text is not allowed, only case IDs and status words"),
        (-0.5, None),
        (False, None),
        (None, None),
        ([[1]], "unsupported value"),
        ([{}], "unsupported value"),
        (list(range(101)), "list too long"),
        (list(range(100)), None),
        ({"a": {"b": {}}}, "nested too deep"),
        ({"a": {"b": 1}}, None),
    ],
)
def test_scenario_values(value: object, reason: str | None) -> None:
    kept, problems = check_e2e_summary({"scenarios": {"s": {"v": value}}})
    if reason is None:
        assert (kept, problems) == ({"scenarios": {"s": {"v": value}}}, [])
    else:
        assert problems
        assert all(problem.endswith(f": {reason}") for problem in problems)


@pytest.mark.parametrize(
    ("data", "problem"),
    [
        ([], "$: not a JSON object"),
        ({"host": []}, "$.host: not an object"),
        ({"host": {"cpus": 0}}, "$.host.cpus: unexpected value"),
        ({"host": {"cpus": 4097}}, "$.host.cpus: unexpected value"),
        ({"host": {"cpus": True}}, "$.host.cpus: unexpected value"),
        ({"host": {"cpus": "2"}}, "$.host.cpus: unexpected value"),
        ({"host": {"machine": "x86 64"}}, "$.host.machine: unexpected value"),
        ({"scenarios": []}, "$.scenarios: not an object"),
        ({"scenarios": {"a": 1}}, "$.scenarios.a: not an object"),
        ({"mode": "ci"}, "$.mode: unexpected value"),
        ({"project": "E2E"}, "$.project: unexpected value"),
        ({"project": "payments"}, "$.project: unexpected value"),
        ({"project": "e2e-1a2b3c4"}, "$.project: unexpected value"),
        ({"host": {"machine": "x" * 17}}, "$.host.machine: unexpected value"),
        ({"finished_at": "2026-12-13 11:00"}, "$.finished_at: unexpected value"),
        ({"started_at": 5}, "$.started_at: unexpected value"),
        (
            {"started_at": "\u0662\u0660\u0662\u0666-12-13T11:00:00Z"},
            "$.started_at: unexpected value",
        ),
        ({"finished_at": "2026-12-13T11:00:00+\uff10\uff10:00"}, "$.finished_at: unexpected value"),
    ],
)
def test_e2e_summary_structure(data: object, problem: str) -> None:
    assert check_e2e_summary(data)[1] == [problem]


def test_host_fields_are_optional() -> None:
    assert check_e2e_summary({"host": {"cpus": None}}) == ({"host": {"cpus": None}}, [])
    assert check_e2e_summary({"host": {}}) == ({"host": {}}, [])


_SCALARS = (
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=True, allow_infinity=True)
    | st.text(max_size=40)
)
_JSONISH = st.recursive(
    _SCALARS,
    lambda inner: (
        st.lists(inner, max_size=5) | st.dictionaries(st.text(max_size=20), inner, max_size=5)
    ),
    max_leaves=30,
)
_ALLOWED_STRING = re.compile(
    r"[A-Z]{2,4}-\d{2}"  # case ID
    r"|[a-z][a-z0-9_/]{0,63}"  # field name or word
    r"|\$|<field \d+>"  # problem paths
    r"|(?:e2e-[0-9a-f]{8}(?:-[a-z]+)?)?"  # project
    r"|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})"  # time
    r"|[A-Za-z][A-Za-z0-9_]{0,15}",  # machine
    re.ASCII,  # ``\d`` is 0-9 only
)
_TOP_KEYS = st.sampled_from(["project", "mode", "started_at", "finished_at", "host", "scenarios"])


@given(
    data=st.dictionaries(_TOP_KEYS | st.text(max_size=12), _JSONISH, max_size=8),
    host=st.dictionaries(st.sampled_from(["cpus", "machine"]) | st.text(max_size=8), _JSONISH),
    scenario=_JSONISH,
)
def test_only_allowlisted_strings_come_out(
    data: dict[str, Any], host: dict[str, Any], scenario: object
) -> None:
    data = {**data, "host": host, "scenarios": {"s": scenario, "t": {"v": scenario}}}
    kept, problems = check_e2e_summary(data)
    inputs = set(_strings(data))
    for text in _strings(kept):
        assert _ALLOWED_STRING.fullmatch(text), text
        assert text in inputs
    for problem in problems:
        path, _, reason = problem.partition(": ")
        assert reason
        parts = re.split(r"\.|\[\d+\]", path)
        assert all(_ALLOWED_STRING.fullmatch(part) for part in parts if part), problem
    json.dumps(kept, allow_nan=False)  # no NaN or infinity survives


def test_the_accepted_residual_risk_is_as_documented() -> None:
    """Identifiers spelled out on purpose pass (module docstring); keep the list honest."""
    spelled_out = {
        "k_0a1b2c3_d4e5f6a": 1,  # hex split by underscores
        "n_411_111_111": 1,  # digits in short groups
        "card": [4111, 1111, 1111, 1111],  # a card number as a list of integers
        "x7qz_k2vm": 1,  # a random token in a name
    }
    data = {"scenarios": {"s": spelled_out}}
    assert check_e2e_summary(data) == (data, [])


def _write_e2e(artifacts: Path, content: bytes | str) -> Path:
    path = artifacts / E2E_SUMMARY
    if isinstance(content, str):
        content = content.encode()
    path.write_bytes(content)
    return path


def test_e2e_section_missing(tmp_path: Path) -> None:
    assert e2e_section(tmp_path) == {
        "status": "missing",
        "path": E2E_SUMMARY,
        "problems": [],
        "summary": None,
    }


def test_e2e_section_valid_and_rejected(tmp_path: Path) -> None:
    _write_e2e(tmp_path, json.dumps(GOOD_E2E))
    assert e2e_section(tmp_path) == {
        "status": "valid",
        "path": E2E_SUMMARY,
        "problems": [],
        "summary": GOOD_E2E,
    }
    bad = {"scenarios": {"load_sanity": {"case": "OPS-12", "url": URL}}}
    _write_e2e(tmp_path, json.dumps(bad))
    section = e2e_section(tmp_path)
    assert section["status"] == "rejected"
    assert section["summary"] == {"scenarios": {"load_sanity": {"case": "OPS-12"}}}
    assert section["problems"] == [
        "$.scenarios.load_sanity.url: text is not allowed, only case IDs and status words"
    ]


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ("{", "not JSON"),
        (b"\xff", "not JSON"),
        ('{"scenarios": {"s": {"v": NaN}}}', "not JSON"),
        ('{"v": Infinity}', "not JSON"),
        (" " * (1 << 20) + "{}", "larger than 1 MiB"),
    ],
)
def test_e2e_section_unreadable(tmp_path: Path, content: str | bytes, reason: str) -> None:
    _write_e2e(tmp_path, content)
    assert e2e_section(tmp_path) == {
        "status": "rejected",
        "path": E2E_SUMMARY,
        "problems": [f"$: {reason}"],
        "summary": None,
    }


def test_e2e_section_exactly_1_mib_is_read(tmp_path: Path) -> None:
    _write_e2e(tmp_path, " " * ((1 << 20) - 2) + "{}")
    assert e2e_section(tmp_path)["status"] == "valid"


def test_e2e_section_is_not_followed_through_a_link_or_into_a_directory(tmp_path: Path) -> None:
    secret = tmp_path / "secret"
    secret.write_text('{"mode": "qa"}', encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / E2E_SUMMARY).symlink_to(secret)
    assert e2e_section(artifacts)["problems"] == ["$: not a regular file"]
    (artifacts / E2E_SUMMARY).unlink()
    (artifacts / E2E_SUMMARY).symlink_to(tmp_path / "nowhere")
    assert e2e_section(artifacts)["problems"] == ["$: not a regular file"]
    (artifacts / E2E_SUMMARY).unlink()
    (artifacts / E2E_SUMMARY).mkdir()
    assert e2e_section(artifacts)["problems"] == ["$: not a regular file"]


def test_e2e_section_open_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_e2e(tmp_path, "{}")

    def denied(path: object, *args: Any, **kwargs: Any) -> Any:
        raise PermissionError(path)

    monkeypatch.setattr(run_report.os, "open", denied)
    assert e2e_section(tmp_path)["problems"] == ["$: PermissionError"]


def test_e2e_section_read_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_e2e(tmp_path, "{}")

    fstat = os.fstat
    calls: list[int] = []

    def broken(descriptor: int) -> os.stat_result:
        calls.append(descriptor)
        if len(calls) == 1:  # only the summary's descriptor; pytest's capture uses fstat too
            raise OSError(5, "I/O error")
        return fstat(descriptor)

    monkeypatch.setattr(run_report.os, "fstat", broken)
    assert e2e_section(tmp_path)["problems"] == ["$: OSError"]


def test_e2e_section_error_while_reading(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_e2e(tmp_path, "{}")

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise OSError(5, "I/O error")

    monkeypatch.setattr(run_report.os, "fdopen", broken)
    assert e2e_section(tmp_path)["problems"] == ["$: OSError"]


def test_e2e_section_that_grew_after_the_size_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_e2e(tmp_path, " " * (1 << 20) + "{}")
    fstat = os.fstat

    def small(descriptor: int) -> os.stat_result:
        info = list(fstat(descriptor))
        info[6] = 2  # st_size as it was a moment ago
        return os.stat_result(info)

    monkeypatch.setattr(run_report.os, "fstat", small)
    assert e2e_section(tmp_path)["problems"] == ["$: larger than 1 MiB"]


def test_e2e_section_replaced_by_a_link_after_a_look_is_not_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whatever the file looked like a moment ago, a link in its place is not followed."""
    target = tmp_path / "elsewhere.json"
    target.write_text('{"mode": "qa"}', encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / E2E_SUMMARY).symlink_to(target)
    regular = target.lstat()
    monkeypatch.setattr(Path, "lstat", lambda path: regular)  # the look before the swap
    assert e2e_section(artifacts)["problems"] == ["$: not a regular file"]


def test_e2e_section_does_not_block_on_a_fifo(tmp_path: Path) -> None:
    os.mkfifo(tmp_path / E2E_SUMMARY)  # nobody writes: a blocking open would hang here
    assert e2e_section(tmp_path)["problems"] == ["$: not a regular file"]


def test_e2e_problems_are_capped(tmp_path: Path) -> None:
    bad = {"scenarios": {"s": {f"field_{n}": "free text" for n in range(60)}}}
    _write_e2e(tmp_path, json.dumps(bad))
    problems = e2e_section(tmp_path)["problems"]
    assert len(problems) == 51
    assert (
        problems[0] == "$.scenarios.s.field_0: text is not allowed, only case IDs and status words"
    )
    assert problems[-1] == "... and 10 more"


# --- artifacts ------------------------------------------------------------------------------


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_every_file_is_listed_with_size_and_sha256(tmp_path: Path) -> None:
    (tmp_path / "junit").mkdir()
    (tmp_path / "junit" / "unit.xml").write_bytes(b"<testsuites/>")
    (tmp_path / "cases.json").write_bytes(b"{}\n")
    (tmp_path / "empty").write_bytes(b"")
    (tmp_path / "coverage-html" / "d").mkdir(parents=True)
    (tmp_path / "coverage-html" / "d" / "x.js").write_bytes(b"x" * 3_000_000)
    (tmp_path / SUMMARY_JSON).write_text("old", encoding="utf-8")
    (tmp_path / SUMMARY_MD).write_text("old", encoding="utf-8")
    (tmp_path / "junit" / SUMMARY_JSON).write_text("kept", encoding="utf-8")
    assert list_artifacts(tmp_path) == [
        {"path": "cases.json", "type": "file", "bytes": 3, "sha256": _sha(b"{}\n")},
        {
            "path": "coverage-html/d/x.js",
            "type": "file",
            "bytes": 3_000_000,
            "sha256": _sha(b"x" * 3_000_000),
        },
        {"path": "empty", "type": "file", "bytes": 0, "sha256": _sha(b"")},
        {"path": "junit/summary.json", "type": "file", "bytes": 4, "sha256": _sha(b"kept")},
        {"path": "junit/unit.xml", "type": "file", "bytes": 13, "sha256": _sha(b"<testsuites/>")},
    ]
    assert list_artifacts(tmp_path / "nowhere") == [
        {
            "path": ".",
            "type": "directory",
            "bytes": None,
            "sha256": None,
            "error": "FileNotFoundError",
        }
    ]


def test_links_and_special_files_are_listed_but_not_read(tmp_path: Path) -> None:
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "api_key").write_text("s3cr3t", encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "key").symlink_to(secret / "api_key")
    (artifacts / "dir").symlink_to(secret)
    os.mkfifo(artifacts / "fifo")
    assert list_artifacts(artifacts) == [
        {"path": "dir", "type": "symlink", "bytes": None, "sha256": None},
        {"path": "fifo", "type": "other", "bytes": None, "sha256": None},
        {"path": "key", "type": "symlink", "bytes": None, "sha256": None},
    ]


def test_files_replaced_after_the_look_are_not_followed_nor_waited_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A FIFO or a link that took a file's place after ``lstat`` is not read: no hang, no leak."""
    target = tmp_path / "elsewhere"
    target.write_text("s3cr3t", encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    os.mkfifo(artifacts / "fifo")  # nobody writes: a blocking open would hang here
    (artifacts / "key").symlink_to(target)
    regular = target.lstat()
    monkeypatch.setattr(Path, "lstat", lambda path: regular)  # the look before the swap
    assert list_artifacts(artifacts) == [
        {"path": "fifo", "type": "file", "bytes": None, "sha256": None, "error": "NotRegularFile"},
        {"path": "key", "type": "file", "bytes": None, "sha256": None, "error": "NotRegularFile"},
    ]


def test_unreadable_files_and_directories_are_listed_with_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "locked").mkdir()
    (tmp_path / "locked" / "inner").write_text("x", encoding="utf-8")
    (tmp_path / "file").write_text("abc", encoding="utf-8")
    scandir = os.scandir

    def failing_scandir(path: Any) -> Any:
        if Path(path).name == "locked":
            raise PermissionError(13, "denied", str(path))
        return scandir(path)

    def failing_sha256(path: Path) -> str:
        raise PermissionError(path)

    monkeypatch.setattr(os, "scandir", failing_scandir)
    monkeypatch.setattr(run_report, "_sha256", failing_sha256)
    assert list_artifacts(tmp_path) == [
        {"path": "file", "type": "file", "bytes": 3, "sha256": None, "error": "PermissionError"},
        {
            "path": "locked",
            "type": "directory",
            "bytes": None,
            "sha256": None,
            "error": "PermissionError",
        },
    ]


# --- the report -----------------------------------------------------------------------------


def _manifest(**changes: Any) -> dict[str, Any]:
    manifest = {
        "run_id": "20261213T110000Z-0a1b2c3d",
        "started_at": "2026-12-13T11:00:00+00:00",
        "commit": SHA,
        "inputs": "f" * 64,
        "images": parse_images(f"payments-qa:ci={ID_A}"),
    }
    return manifest | changes


def _step(command: str, step: str, status: str = "passed", code: int | None = 0) -> dict[str, Any]:
    return {
        "command": command,
        "step": step,
        "status": status,
        "exit_code": code,
        "seconds": 1.5,
        "log": f"logs/{command}.{step}.log",
    }


def _qa_summary(*invocations: dict[str, Any], passed: bool = True) -> dict[str, Any]:
    return {"run_id": "r", "passed": passed, "invocations": list(invocations)}


def _all_reports(artifacts: Path, *, mutation: bool = False) -> None:
    for _name, path, tier in REPORTS:
        if tier == "P0" or mutation:
            (artifacts / path).parent.mkdir(parents=True, exist_ok=True)
            (artifacts / path).write_text("{}", encoding="utf-8")


def test_report_of_a_complete_run(tmp_path: Path) -> None:
    _all_reports(tmp_path)
    invocations = (
        {"command": "check", "tier": None, "steps": [_step("check", "mypy")]},
        {"command": "unit", "tier": None, "steps": [_step("unit", "pytest", "failed", 1)]},
        {"command": "unit", "tier": None, "steps": [_step("unit", "pytest")]},
        {"command": "coverage-gate", "tier": "P0", "steps": [_step("coverage-gate", "combine")]},
    )
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary(*invocations),
        finished_at=FINISHED,
    )
    assert {key: report[key] for key in report if key not in ("artifacts", "reports", "e2e")} == {
        "report_version": 1,
        "run_id": "20261213T110000Z-0a1b2c3d",
        "commit": SHA,
        "inputs_hash": "f" * 64,
        "tier": "P0",
        "started_at": "2026-12-13T11:00:00+00:00",
        "finished_at": FINISHED,
        "result": "passed",
        "passed": True,
        "complete": True,
        "images": {
            "status": "recorded",
            "entries": [{"reference": "payments-qa:ci", "id": ID_A}],
            "rejected": 0,
        },
        "steps": [
            {
                "command": "check",
                "step": "mypy",
                "status": "passed",
                "exit_code": 0,
                "seconds": 1.5,
            },
            {
                "command": "unit",
                "step": "pytest",
                "status": "passed",
                "exit_code": 0,
                "seconds": 1.5,
            },
            {
                "command": "coverage-gate",
                "step": "combine",
                "status": "passed",
                "exit_code": 0,
                "seconds": 1.5,
            },
        ],
    }
    assert [item["status"] for item in report["reports"]] == [
        *["present"] * (len(REPORTS) - 1),
        "not required",
    ]
    assert report["e2e"] == {"status": "valid", "path": E2E_SUMMARY, "problems": [], "summary": {}}
    assert {item["path"] for item in report["artifacts"]} == {
        path for _, path, t in REPORTS if t == "P0"
    }


def test_missing_reports_are_reported_as_missing(tmp_path: Path) -> None:
    (tmp_path / "junit").mkdir()
    (tmp_path / "junit" / "unit.xml").write_text("x", encoding="utf-8")
    (tmp_path / "coverage.json").symlink_to(tmp_path / "junit" / "unit.xml")  # not a report
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary({"tier": "P1", "steps": []}),
        finished_at=FINISHED,
    )
    statuses = {item["name"]: item["status"] for item in report["reports"]}
    assert statuses["junit-unit"] == "present"
    assert statuses["coverage-json"] == "missing"
    assert statuses["mutation"] == "missing"  # required from P1
    assert [name for name, status in statuses.items() if status == "present"] == ["junit-unit"]
    assert report["complete"] is False
    assert report["e2e"]["status"] == "missing"
    # The verdict comes from qa-summary.json, which from P1 needs the mutation gate's pass;
    # completeness is a separate field.
    assert report["passed"] is True


def test_mutation_report_counts_when_present(tmp_path: Path) -> None:
    _all_reports(tmp_path, mutation=True)
    (tmp_path / E2E_SUMMARY).write_text(json.dumps(GOOD_E2E), encoding="utf-8")
    (tmp_path / "mutation").mkdir()
    (tmp_path / "mutation" / "survivors.txt").write_text("", encoding="utf-8")
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary({"tier": "P2", "steps": []}),
        finished_at=FINISHED,
    )
    assert all(item["status"] == "present" for item in report["reports"])
    assert report["complete"] is True
    assert report["e2e"]["status"] == "valid"
    assert "mutation/survivors.txt" in {item["path"] for item in report["artifacts"]}


@pytest.mark.parametrize(
    ("e2e", "qa_passed", "passed"),
    [
        (None, True, True),
        (GOOD_E2E, True, True),
        ({"scenarios": {"s": {"payment_id": PAYMENT_ID}}}, True, False),
        (GOOD_E2E, False, False),
    ],
)
def test_verdict(tmp_path: Path, e2e: object, qa_passed: bool, passed: bool) -> None:
    if e2e is not None:
        (tmp_path / E2E_SUMMARY).write_text(json.dumps(e2e), encoding="utf-8")
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary(passed=qa_passed),
        finished_at=FINISHED,
    )
    assert report["passed"] is passed
    assert PAYMENT_ID not in json.dumps(report)


def test_unknown_values_are_explicit(tmp_path: Path) -> None:
    manifest = {"run_id": "r", "commit": "not a sha", "inputs": None, "images": "x"}
    report = build(
        artifacts=tmp_path,
        manifest=manifest,
        qa_summary={"passed": "yes", "invocations": ["x", {"tier": "P9", "steps": "x"}]},
        finished_at=FINISHED,
    )
    assert (report["commit"], report["inputs_hash"], report["started_at"]) == (UNKNOWN,) * 3
    assert report["images"] == {"status": "invalid", "entries": [], "rejected": 1}
    assert report["tier"] is None
    assert report["steps"] == []
    assert report["passed"] is False
    no_images = build(
        artifacts=tmp_path,
        manifest={"run_id": "r", "commit": None},
        qa_summary={},
        finished_at=FINISHED,
    )
    assert no_images["images"]["status"] == UNKNOWN
    assert no_images["commit"] == UNKNOWN


def test_malformed_steps_are_ignored(tmp_path: Path) -> None:
    invocation = {"steps": ["x", _step("check", "mypy"), {"command": "check"}]}
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary(invocation),
        finished_at=FINISHED,
    )
    assert [(s["command"], s["step"], s["status"]) for s in report["steps"]] == [
        ("check", "mypy", "passed"),
        ("check", None, None),
    ]


def test_markdown(tmp_path: Path) -> None:
    (tmp_path / "junit").mkdir()
    (tmp_path / "junit" / "unit.xml").write_text("x", encoding="utf-8")
    bad = {"scenarios": {"s": {"case": "OPS-12"}, "t": {"url": URL}}}
    (tmp_path / E2E_SUMMARY).write_text(json.dumps(bad), encoding="utf-8")
    invocation = {
        "tier": "P0",
        "steps": [_step("check", "mypy"), _step("e2e", "-", "skipped", None)],
    }
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(images=parse_images(f"payments-qa:ci={ID_A} bad!")),
        qa_summary=_qa_summary(invocation, passed=False),
        finished_at=FINISHED,
    )
    text = render_markdown(report)
    assert text.startswith("# QA run 20261213T110000Z-0a1b2c3d\n\n- Result: FAILED\n")
    assert "- Reports: missing junit/test.xml, junit/e2e.xml, coverage.json" in text
    assert f"- Commit: {SHA}\n" in text
    assert "- Tier: P0\n" in text
    assert "- Images: invalid (1 entries rejected)\n" in text
    assert f"  - `payments-qa:ci` {ID_A}\n" in text
    assert "| check/mypy | passed | 0 | 1.5 |" in text
    assert "| e2e/- | skipped | - | 1.5 |" in text
    assert "| junit-unit | `junit/unit.xml` | present |" in text
    assert "| mutation | `mutation.json` | not required |" in text
    assert "- Summary: rejected, 2 scenarios\n" in text
    assert "  - $.scenarios.t.url: text is not allowed" in text
    assert "2 files in the run directory" in text
    assert URL not in text
    assert text.endswith("\n")


def test_markdown_of_an_empty_run(tmp_path: Path) -> None:
    report = build(
        artifacts=tmp_path,
        manifest={"run_id": "r"},
        qa_summary={},
        finished_at=FINISHED,
    )
    text = render_markdown(report)
    assert "- Tier: none\n" in text
    assert "- Images: unknown\n" in text
    assert "- Commit: unknown\n" in text
    assert "- Summary: missing, 0 scenarios\n" in text
    report["complete"] = True
    assert "- Reports: complete\n" in render_markdown(report)


def test_write_leaves_both_files_and_never_lists_itself(tmp_path: Path) -> None:
    (tmp_path / "cases.json").write_text("{}", encoding="utf-8")
    first = write(
        artifacts=tmp_path, manifest=_manifest(), qa_summary=_qa_summary(), finished_at=FINISHED
    )
    second = write(
        artifacts=tmp_path, manifest=_manifest(), qa_summary=_qa_summary(), finished_at=FINISHED
    )
    assert first == second
    assert json.loads((tmp_path / SUMMARY_JSON).read_text(encoding="utf-8")) == second
    assert (tmp_path / SUMMARY_MD).read_text(encoding="utf-8") == render_markdown(second)
    assert [item["path"] for item in second["artifacts"]] == ["cases.json"]


def test_write_reports_the_e2e_section_it_is_given(tmp_path: Path) -> None:
    """The caller's checked section is reported as is; the file is not read a second time."""
    _write_e2e(tmp_path, json.dumps(GOOD_E2E))  # changed after the caller checked it
    checked = {"status": "rejected", "path": E2E_SUMMARY, "problems": ["$: not JSON"]}
    checked["summary"] = None
    report = write(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary(),
        finished_at=FINISHED,
        e2e=checked,
    )
    assert report["e2e"] == checked
    assert (report["result"], report["passed"]) == ("failed", False)
    assert "  - $: not JSON\n" in (tmp_path / SUMMARY_MD).read_text(encoding="utf-8")


# --- review follow-ups: names, real E2E summaries, manifest values, file names --------------

HEX_SECRET = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
# What the E2E suite (tests/e2e/summary.py) writes: a host run where every payment settled, and
# a run in the qa container where the wait for OPS-12 ran out.
E2E_HOST_SETTLED: dict[str, Any] = {
    "finished_at": "2026-12-13T11:20:41+00:00",
    "host": {"cpus": 2, "machine": "x86_64"},
    "mode": "host",
    "project": "e2e-0a1b2c3d",
    "scenarios": {
        "cold_start": {"case": "OPS-01", "seconds": 95.3},
        "database_outage": {"case": "OPS-06", "ready_after_restart_seconds": 4.2},
        "load_sanity": {
            "burst_seconds": 0.84,
            "case": "OPS-12",
            "created_to_delivered": {
                "count": 50,
                "max_seconds": 4.012,
                "p50_seconds": 1.234,
                "p95_seconds": 3.456,
            },
            "settle_span_seconds": 12.3,
            "dead_letter_rows": 0,
            "deadline_seconds": 300,
            "delivered": 50,
            "dlq_messages": 0,
            "outcomes": {"failed": 5, "succeeded": 45},
            "payments": 50,
            "settled": True,
            "unhandled_work_rows": 0,
        },
    },
    "started_at": "2026-12-13T11:02:10+00:00",
}
E2E_QA_UNSETTLED: dict[str, Any] = {
    "finished_at": "2026-12-13T11:20:41+00:00",
    "host": {"cpus": 4, "machine": "aarch64"},
    "mode": "qa",
    "project": "",
    "scenarios": {
        "load_sanity": {
            "case": "OPS-12",
            "payments": 50,
            "settled": False,
            "states": {
                "failed/dead_letter": 1,
                "failed/retry": 2,
                "pending/not_ready": 3,
                "succeeded/delivered": 40,
                "succeeded/scheduled": 4,
            },
        }
    },
    "started_at": "2026-12-13T11:02:10+00:00",
}


@pytest.mark.parametrize("data", [E2E_HOST_SETTLED, E2E_QA_UNSETTLED], ids=["settled", "unsettled"])
def test_summaries_of_the_e2e_suite_pass(data: dict[str, Any]) -> None:
    assert check_e2e_summary(data) == (data, [])


@pytest.mark.parametrize(
    "name",
    [
        HEX_SECRET,  # generated keys are token_bytes(32).hex()
        "deadbeef",
        "key_0123abcd",
        "x4111111111111111",
        "x4111111111111111/y4111",
        "a1111111111111111111111111111111",
        "card_4111",
        "user_at_example_com",
        "webhook_mock/www",
        "https_host",
        "a" * 33,
        "a/b/c",
        "Upper",
        "",
    ],
)
def test_names_that_could_carry_data_are_refused(name: str) -> None:
    candidate: object = name
    assert not run_report.safe_name(candidate)
    data = {"scenarios": {"s": {name: 1}, name: {}}}
    kept, problems = check_e2e_summary(data)
    assert kept == {"scenarios": {"s": {}}}
    assert len(problems) == 2
    if name:
        assert name not in json.dumps([kept, problems])


@pytest.mark.parametrize(
    "name",
    [
        "p50_seconds",
        "p999",
        "settle_span_seconds",
        "succeeded/delivered",
        "dead_letter",
    ],
)
def test_names_of_measurements_are_fine(name: str) -> None:
    assert run_report.safe_name(name)


def test_hex_secret_as_a_value_is_refused() -> None:
    data = {"scenarios": {"s": {"key": HEX_SECRET, "n": [HEX_SECRET]}}}
    kept, problems = check_e2e_summary(data)
    assert kept == {"scenarios": {"s": {"n": []}}}
    assert len(problems) == 2
    assert HEX_SECRET not in json.dumps([kept, problems])


@pytest.mark.parametrize(
    ("changes", "field"),
    [
        ({"run_id": "../x"}, "run_id"),
        ({"run_id": None}, "run_id"),
        ({"inputs": "f" * 63}, "inputs_hash"),
        ({"inputs": "F" * 64}, "inputs_hash"),
        ({"started_at": "yesterday"}, "started_at"),
        ({"commit": "abc"}, "commit"),
    ],
)
def test_manifest_values_are_checked_before_they_are_shown(
    tmp_path: Path, changes: dict[str, Any], field: str
) -> None:
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(**changes),
        qa_summary=_qa_summary(),
        finished_at=FINISHED,
    )
    assert report[field] == UNKNOWN
    assert "../x" not in render_markdown(report)


@pytest.mark.parametrize(
    ("invocations", "qa_passed", "e2e", "result"),
    [
        ([], False, None, "in progress"),
        ([{"exit_code": 0, "interrupted": False}], False, None, "in progress"),
        ([{"exit_code": 0, "interrupted": False}], True, None, "passed"),
        ([{"exit_code": 1, "interrupted": False}], False, None, "failed"),
        ([{"exit_code": 130, "interrupted": True}], False, None, "failed"),
        ([{"exit_code": 0, "interrupted": False}], True, {"mode": "ci"}, "failed"),
    ],
)
def test_result_tells_a_run_in_progress_from_a_failed_one(
    tmp_path: Path,
    invocations: list[dict[str, Any]],
    qa_passed: bool,
    e2e: object,
    result: str,
) -> None:
    if e2e is not None:
        (tmp_path / E2E_SUMMARY).write_text(json.dumps(e2e), encoding="utf-8")
    report = build(
        artifacts=tmp_path,
        manifest=_manifest(),
        qa_summary=_qa_summary(*invocations, passed=qa_passed),
        finished_at=FINISHED,
    )
    assert report["result"] == result
    line = {"passed": "passed", "failed": "FAILED", "in progress": "in progress"}[result]
    assert f"- Result: {line}\n" in render_markdown(report)


def test_file_names_that_are_not_utf8_are_escaped(tmp_path: Path) -> None:
    directory = os.fsencode(tmp_path)
    with open(os.path.join(directory, b"bad\xff.log"), "wb") as stream:  # noqa: PTH123, PTH118
        stream.write(b"x")
    os.mkdir(os.path.join(directory, b"dir\xfe"))  # noqa: PTH102, PTH118
    os.symlink(b"nowhere", os.path.join(directory, b"dir\xfe", b"link\xfd"))  # noqa: PTH118, PTH211
    report = write(
        artifacts=tmp_path, manifest=_manifest(), qa_summary=_qa_summary(), finished_at=FINISHED
    )
    assert [item["path"] for item in report["artifacts"]] == [
        "bad\\xff.log",
        "dir\\xfe/link\\xfd",
    ]
    assert json.loads((tmp_path / SUMMARY_JSON).read_text(encoding="utf-8")) == report
