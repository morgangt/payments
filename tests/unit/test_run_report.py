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
        (10**12, "number out of range"),
        (-(10**12), "number out of range"),
        (1e12, "number out of range"),
        (float("nan"), "number out of range"),
        (float("inf"), "number out of range"),
        ("Text", "text is not allowed, only case IDs and words"),
        ("ops-12", "text is not allowed, only case IDs and words"),
        ("OPS-123", "text is not allowed, only case IDs and words"),
        ("a" * 33, "text is not allowed, only case IDs and words"),
        ("failed/declined", None),
        ("failed/declined/x", "text is not allowed, only case IDs and words"),
        ("", "text is not allowed, only case IDs and words"),
        (10**12 - 1, None),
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
    r"|[A-Za-z][A-Za-z0-9_]{0,15}"  # machine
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
        "$.scenarios.load_sanity.url: text is not allowed, only case IDs and words"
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


def test_e2e_section_read_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_e2e(tmp_path, "{}")

    def read_bytes(path: Path) -> bytes:
        raise PermissionError(path)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    assert e2e_section(tmp_path)["problems"] == ["$: PermissionError"]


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
    assert report["passed"] is True  # the verdict of the checks; completeness is separate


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
