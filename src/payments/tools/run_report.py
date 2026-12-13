"""Final report of a qa run: ``summary.json`` and ``summary.md`` (test plan §9.4; plan task 7.4).

Written by ``payments.tools.qa`` at the end of every invocation, so the last command of a run
leaves the final version (``qa all`` included). The report holds the run ID, the commit, the
inputs hash, the tier, start and end times, the latest status of every step, the image versions,
the presence of each report §9.4 asks for, the checked E2E summary and every file of the run
directory with its size and SHA-256. It never holds environment values: the commit and image
references are accepted only in their exact syntax, anything else is counted, not copied.

**Image versions** come from the host, which is the only side that knows them (the qa container
has no Docker): ``QA_IMAGES`` holds whitespace-separated ``<reference>=<image ID>`` entries,
for example::

    QA_IMAGES="payments-qa:ci=sha256:<64 hex> postgres:17.12-trixie@sha256:<64 hex>=sha256:<64 hex>"

A reference without an ID (``payments-qa:ci=`` or just ``payments-qa:ci``) is recorded with the
ID ``unknown``. Without ``QA_IMAGES`` the images are ``unknown``; malformed entries make them
``invalid`` and are counted, never copied.

**E2E summary** (``e2e-summary.json`` in the run directory, written by the E2E suite)::

    {
      "project": "e2e-<8 hex digits>[-<word>]",       compose project name, may be ""
      "mode": "qa" | "host",
      "started_at": "<ISO 8601>", "finished_at": "<ISO 8601>",
      "host": {"cpus": <int or null>, "machine": "x86_64"},
      "scenarios": {
        "<name>": {"case": "OPS-12", "outcome": "passed" | "failed", "seconds": 1.5,
                   "payments": 50, "outcomes": {"succeeded": 45, "failed": 5}, ...}
      }
    }

Every top-level key is optional, no other key is allowed. Inside a scenario:

* a field name is one or two lowercase parts joined by ``/`` (``p95_seconds``,
  ``succeeded/delivered``), each ``[a-z][a-z0-9_]*`` of at most 32 characters, with no run of
  4 or more digits, no run of 8 or more hex characters (``[0-9a-f]``) and no URL or host part
  (``http``, ``www``, ``com``, ...): so no card numbers, hex keys or addresses;
* a value is ``null``, a boolean, an integer below 10^9 in magnitude, a float below 10^6 with
  at most three decimals (seconds rounded to milliseconds), a case ID (``OPS-12``), a status
  word of the service or a test outcome (``succeeded``, ``not_ready``, ``passed``; two of them
  joined by ``/``), a list of up to 100 such scalars, or an object of the same kind (three
  levels at most).

Free text, identifiers, URLs, keys, e-mail addresses and anything else fail the check: the field
is left out of the report and named in ``problems`` by its path (an unacceptable field name is
replaced with its position; at most 50 problems are listed), and the run fails, because the file
itself is published with the artifacts.

**Accepted residual risk.** The allowlist catches values that look like identifiers or secrets,
not every way of spelling one out. These still pass, but only if the suite writes them on
purpose: a hex secret split by underscores into runs of fewer than 8 characters
(``k_0a1b2c3_d4e5f6a``), digits in groups of 3 or fewer (``n_411_111_111``), a card number as a
list of integers (``[4111, 1111, 1111, 1111]``), and random ``[a-z0-9]`` tokens in names
(``x7qz_k2vm``). Nothing the suite takes from a response or a log ends up there by accident:
strings are only case IDs and status words, and numbers are counts and durations. Changes to
what the suite writes into the summary need review with this list in mind.
"""

from __future__ import annotations

import errno
import hashlib
import json
import math
import os
import re
import stat
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, TypeIs

from payments.domain.constants import FailureCode, PaymentStatus, WebhookStatus
from payments.tools.cases_report import TIERS, ReportError, tier_rank, validate_run_id

SUMMARY_JSON: Final = "summary.json"
SUMMARY_MD: Final = "summary.md"
E2E_SUMMARY: Final = "e2e-summary.json"
REPORT_VERSION: Final = 1
UNKNOWN: Final = "unknown"
IMAGES_ENV: Final = "QA_IMAGES"

COMMIT_RE: Final = re.compile(r"[0-9a-f]{7,40}")
# Docker reference: [registry[:port]/]path[:tag][@sha256:digest], lowercase path components.
_COMPONENT: Final = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
_REGISTRY: Final = r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9-]+)*(?::[0-9]{1,5})?/"
_REFERENCE_RE: Final = re.compile(
    rf"(?:{_REGISTRY})?{_COMPONENT}(?:/{_COMPONENT})*(?::[A-Za-z0-9_][A-Za-z0-9_.-]{{0,127}})?"
    r"(?:@sha256:[0-9a-f]{64})?"
)
_IMAGE_ID_RE: Final = re.compile(r"sha256:[0-9a-f]{64}")
_MAX_REFERENCE: Final = 255
_MAX_IMAGES: Final = 64

# The reports test plan §9.4 asks for: name, path in the run directory, lowest tier needing it.
REPORTS: Final = (
    ("junit-unit", "junit/unit.xml", "P0"),
    ("junit-test", "junit/test.xml", "P0"),
    ("junit-e2e", "junit/e2e.xml", "P0"),
    ("coverage-json", "coverage.json", "P0"),
    ("coverage-xml", "coverage.xml", "P0"),
    ("coverage-html", "coverage-html/index.html", "P0"),
    ("cases", "cases.json", "P0"),
    ("coverage-gate", "coverage-gate.json", "P0"),
    ("lint", "static/ruff.json", "P0"),
    ("types", "static/mypy.xml", "P0"),
    ("e2e-summary", E2E_SUMMARY, "P0"),
    ("mutation", "mutation.json", "P1"),
)

_E2E_KEYS: Final = frozenset({"project", "mode", "started_at", "finished_at", "host", "scenarios"})
# The E2E suite's own project names (``e2e-`` and 8 random hex digits), or "" in the qa container.
_PROJECT_RE: Final = re.compile(r"(?:e2e-[0-9a-f]{8}(?:-[a-z]{1,16})?)?")
# ``[0-9]``, not ``\d``, which also matches the digits of other scripts (fullwidth, Arabic-Indic).
_TIME_RE: Final = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?"
    r"(?:Z|[+-][0-9]{2}:[0-9]{2})"
)
_MODE_RE: Final = re.compile(r"qa|host")
_MACHINE_RE: Final = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,15}")  # platform.machine()
_NAME_RE: Final = re.compile(r"[a-z][a-z0-9_]{0,31}(?:/[a-z][a-z0-9_]{0,31})?")
_DIGITS_RE: Final = re.compile(r"[0-9]{4,}")
_HEX_RE: Final = re.compile(r"[0-9a-f]{8,}")
_HOST_PARTS: Final = frozenset({"http", "https", "www", "mailto", "com", "net", "org", "ru", "io"})
_CASE_RE: Final = re.compile(r"[A-Z]{2,4}-[0-9]{2}")
_WORDS: Final = frozenset(
    {
        *(status.value for status in PaymentStatus),
        *(code.value for code in FailureCode),
        *(status.value for status in WebhookStatus),
        *("passed", "failed", "skipped", "error", "timeout"),
    }
)
_MAX_INT: Final = 10**9
_MAX_FLOAT: Final = 10.0**6
_MAX_PROBLEMS: Final = 50
_HASH_RE: Final = re.compile(r"[0-9a-f]{64}")
_MAX_LIST: Final = 100
_MAX_DEPTH: Final = 3
_MAX_E2E_BYTES: Final = 1 << 20


# --- image versions -------------------------------------------------------------------------


def parse_images(value: str | None) -> dict[str, Any]:
    """``QA_IMAGES`` as ``{"status", "entries": [{"reference", "id"}], "rejected"}``.

    ``status`` is ``unknown`` without entries, ``invalid`` when any entry was rejected and
    ``recorded`` otherwise. Rejected entries are only counted.
    """
    entries: list[dict[str, str]] = []
    rejected = 0
    for token in (value or "").split():
        reference, _, image_id = token.partition("=")
        entry = {"reference": reference, "id": image_id or UNKNOWN}
        if len(entries) < _MAX_IMAGES and _valid_image(entry):
            entries.append(entry)
        else:
            rejected += 1
    return _images(entries, rejected)


def restore_images(record: object) -> dict[str, Any]:
    """Images as stored in ``qa-run.json``, checked again; a damaged record is ``invalid``."""
    if record is None:
        return _images([], 0)
    if not isinstance(record, dict):
        return _images([], 1)
    entries = record.get("entries")
    rejected = record.get("rejected")
    if (
        not isinstance(entries, list)
        or len(entries) > _MAX_IMAGES
        or not all(isinstance(entry, dict) and _valid_image(entry) for entry in entries)
        or type(rejected) is not int
        or rejected < 0
    ):
        return _images([], 1)
    return _images([{"reference": e["reference"], "id": e["id"]} for e in entries], rejected)


def _valid_image(entry: Mapping[str, Any]) -> bool:
    reference, image_id = entry.get("reference"), entry.get("id")
    return (
        set(entry) == {"reference", "id"}
        and isinstance(reference, str)
        and len(reference) <= _MAX_REFERENCE
        and _REFERENCE_RE.fullmatch(reference) is not None
        and isinstance(image_id, str)
        and (image_id == UNKNOWN or _IMAGE_ID_RE.fullmatch(image_id) is not None)
    )


def _images(entries: list[dict[str, str]], rejected: int) -> dict[str, Any]:
    status = "invalid" if rejected else "recorded" if entries else UNKNOWN
    return {"status": status, "entries": entries, "rejected": rejected}


# --- the E2E summary ------------------------------------------------------------------------


@dataclass(slots=True)
class _Check:
    problems: list[str]

    def scalar(self, value: object, path: str) -> bool:
        if value is None or isinstance(value, bool):
            return True
        if isinstance(value, int):
            return self._expect(abs(value) < _MAX_INT, path, "number out of range")
        if isinstance(value, float):
            ok = math.isfinite(value) and abs(value) < _MAX_FLOAT and round(value, 3) == value
            return self._expect(ok, path, "number out of range or too precise")
        if isinstance(value, str):
            ok = bool(_CASE_RE.fullmatch(value)) or _status_words(value)
            return self._expect(ok, path, "text is not allowed, only case IDs and status words")
        return self._expect(False, path, "unsupported value")

    def value(self, value: object, path: str, depth: int) -> tuple[bool, object]:
        if isinstance(value, dict):
            if depth >= _MAX_DEPTH:
                return self._expect(False, path, "nested too deep"), None
            return True, self.fields(value, path, depth + 1)
        if isinstance(value, list):
            if len(value) > _MAX_LIST:
                return self._expect(False, path, "list too long"), None
            kept = [item for i, item in enumerate(value) if self.scalar(item, f"{path}[{i}]")]
            return True, kept
        return self.scalar(value, path), value

    def fields(self, data: Mapping[object, object], path: str, depth: int) -> dict[str, object]:
        kept: dict[str, object] = {}
        for position, (key, value) in enumerate(data.items()):
            if not safe_name(key):
                self._expect(False, f"{path}.<field {position + 1}>", "field name is not allowed")
                continue
            ok, clean = self.value(value, f"{path}.{key}", depth)
            if ok:
                kept[key] = clean
        return kept

    def _expect(self, condition: bool, path: str, reason: str) -> bool:
        if not condition:
            self.problems.append(f"{path}: {reason}")
        return condition


def safe_name(name: object) -> TypeIs[str]:
    """Whether ``name`` may be a field or scenario name of the E2E summary."""
    return (
        isinstance(name, str)
        and _NAME_RE.fullmatch(name) is not None
        and _DIGITS_RE.search(name) is None
        and _HEX_RE.search(name) is None
        and _HOST_PARTS.isdisjoint(re.split(r"[_/]", name))
    )


def _status_words(value: str) -> bool:
    parts = value.split("/")
    return len(parts) <= 2 and all(part in _WORDS for part in parts)


def check_e2e_summary(data: object) -> tuple[dict[str, Any], list[str]]:
    """The anonymised part of an E2E summary and the problems found (paths, never values)."""
    check = _Check([])
    if not isinstance(data, dict):
        return {}, ["$: not a JSON object"]
    kept: dict[str, Any] = {}
    for position, key in enumerate(data):
        if key not in _E2E_KEYS:
            check.problems.append(f"$.<field {position + 1}>: field is not allowed")
    for key, pattern in (
        ("project", _PROJECT_RE),
        ("mode", _MODE_RE),
        ("started_at", _TIME_RE),
        ("finished_at", _TIME_RE),
    ):
        if key in data:
            value = data[key]
            if isinstance(value, str) and pattern.fullmatch(value):
                kept[key] = value
            else:
                check.problems.append(f"$.{key}: unexpected value")
    if "host" in data:
        kept["host"] = _host(data["host"], check)
    if "scenarios" in data:
        scenarios = data["scenarios"]
        if isinstance(scenarios, dict):
            kept["scenarios"] = {
                name: check.fields(fields, f"$.scenarios.{name}", 1)
                for name, fields in _scenarios(scenarios, check)
            }
        else:
            check.problems.append("$.scenarios: not an object")
    return kept, check.problems


def _host(host: object, check: _Check) -> dict[str, Any]:
    if not isinstance(host, dict):
        check.problems.append("$.host: not an object")
        return {}
    kept: dict[str, Any] = {}
    for position, key in enumerate(host):
        if key not in ("cpus", "machine"):
            check.problems.append(f"$.host.<field {position + 1}>: field is not allowed")
    cpus, machine = host.get("cpus"), host.get("machine")
    if "cpus" in host:
        if cpus is None or (type(cpus) is int and 0 < cpus <= 4096):
            kept["cpus"] = cpus
        else:
            check.problems.append("$.host.cpus: unexpected value")
    if "machine" in host:
        if isinstance(machine, str) and _MACHINE_RE.fullmatch(machine):
            kept["machine"] = machine
        else:
            check.problems.append("$.host.machine: unexpected value")
    return kept


def _scenarios(scenarios: Mapping[object, object], check: _Check) -> Iterator[tuple[str, Any]]:
    for position, (name, fields) in enumerate(scenarios.items()):
        if not safe_name(name):
            check.problems.append(f"$.scenarios.<field {position + 1}>: name is not allowed")
        elif not isinstance(fields, dict):
            check.problems.append(f"$.scenarios.{name}: not an object")
        else:
            yield name, fields


class _Unreadable(Exception):
    """The E2E summary cannot be read as JSON; the message is the reason."""


_OPEN_FLAGS: Final = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC


class NotRegularFile(OSError):
    """The path is a symlink, a directory, a FIFO or a device, not a regular file."""


def open_regular(path: Path) -> tuple[int, os.stat_result]:
    """A descriptor of the regular file ``path`` and its ``fstat``; the caller closes it.

    The file is checked through the open descriptor, never by name first: a symlink is not
    followed (``O_NOFOLLOW``) and a FIFO does not block the open (``O_NONBLOCK``), even if
    either replaced the file right after the caller looked at it. Both, like anything else that
    is not a regular file, raise ``NotRegularFile``.
    """
    try:
        descriptor = os.open(path, _OPEN_FLAGS)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise NotRegularFile(errno.ELOOP, "a symbolic link", str(path)) from None
        raise
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise NotRegularFile(errno.EINVAL, "not a regular file", str(path))
    except OSError:
        os.close(descriptor)
        raise
    return descriptor, info


def _load(path: Path) -> object:
    """The parsed summary, read through ``open_regular``."""
    try:
        descriptor, info = open_regular(path)
    except NotRegularFile:
        raise _Unreadable("not a regular file") from None
    except OSError as exc:
        raise _Unreadable(exc.__class__.__name__) from None
    try:
        if info.st_size > _MAX_E2E_BYTES:
            raise _Unreadable("larger than 1 MiB")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            raw = stream.read(_MAX_E2E_BYTES + 1)  # it may have grown since
    except OSError as exc:
        raise _Unreadable(exc.__class__.__name__) from None
    finally:
        os.close(descriptor)
    if len(raw) > _MAX_E2E_BYTES:
        raise _Unreadable("larger than 1 MiB")
    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except ValueError:
        raise _Unreadable("not JSON") from None


def _reject_constant(name: str) -> object:
    raise ValueError(name)


def e2e_section(artifacts: Path) -> dict[str, Any]:
    """``missing``, ``valid`` or ``rejected``, with the anonymised summary and the problems."""
    path = artifacts / E2E_SUMMARY
    section: dict[str, Any] = {"status": "missing", "path": E2E_SUMMARY}
    if not path.exists() and not path.is_symlink():
        return section | {"problems": [], "summary": None}
    try:
        data = _load(path)
    except _Unreadable as exc:
        return section | {"status": "rejected", "problems": [f"$: {exc}"], "summary": None}
    summary, problems = check_e2e_summary(data)
    if len(problems) > _MAX_PROBLEMS:
        hidden = len(problems) - _MAX_PROBLEMS
        problems = [*problems[:_MAX_PROBLEMS], f"... and {hidden} more"]
    return section | {
        "status": "rejected" if problems else "valid",
        "problems": problems,
        "summary": summary,
    }


# --- artifacts ------------------------------------------------------------------------------


def _sha256(descriptor: int) -> str:
    digest = hashlib.sha256()
    with os.fdopen(descriptor, "rb", closefd=False) as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def list_artifacts(artifacts: Path) -> list[dict[str, Any]]:
    """Every file under ``artifacts`` with its size and SHA-256, sorted by path.

    Only regular files are hashed, through ``open_regular``; symbolic links are listed but never
    followed, and anything that cannot be read (or was replaced by something that is not a
    regular file since the directory was listed) is listed with an ``error``. The report files
    themselves are left out.
    """
    listed: list[dict[str, Any]] = []

    def unreadable(exc: OSError) -> None:
        name = _relative(Path(str(exc.filename)), artifacts)
        listed.append(_entry(name, "directory") | {"error": exc.__class__.__name__})

    for directory, dirs, names in os.walk(artifacts, onerror=unreadable):
        here = Path(directory)
        links = [item for item in dirs if (here / item).is_symlink()]
        listed.extend(_describe(here / name, artifacts) for name in [*names, *links])
    skip = {SUMMARY_JSON, SUMMARY_MD}
    return sorted((item for item in listed if item["path"] not in skip), key=lambda i: i["path"])


def _relative(path: Path, artifacts: Path) -> str:
    """``path`` relative to ``artifacts``; bytes that are not UTF-8 become ``\\xNN``."""
    return os.fsencode(path.relative_to(artifacts).as_posix()).decode("utf-8", "backslashreplace")


def _entry(path: str, kind: str) -> dict[str, Any]:
    return {"path": path, "type": kind, "bytes": None, "sha256": None}


def _describe(path: Path, artifacts: Path) -> dict[str, Any]:
    entry = _entry(_relative(path, artifacts), "file")
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            return entry | {"type": "symlink" if stat.S_ISLNK(info.st_mode) else "other"}
        descriptor, info = open_regular(path)  # it may have been replaced since the look
        try:
            entry["bytes"] = info.st_size
            entry["sha256"] = _sha256(descriptor)
        finally:
            os.close(descriptor)
    except OSError as exc:
        entry["error"] = exc.__class__.__name__
    return entry


# --- the report -----------------------------------------------------------------------------


def _tier(invocations: Sequence[Mapping[str, Any]]) -> str | None:
    tiers = [item.get("tier") for item in invocations if item.get("tier") in TIERS]
    return str(tiers[-1]) if tiers else None


def _latest_steps(invocations: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    latest: dict[tuple[str, str], dict[str, Any]] = {}
    for invocation in invocations:
        steps = invocation.get("steps")
        for step in steps if isinstance(steps, list) else []:
            if isinstance(step, dict):
                key = (str(step.get("command")), str(step.get("step")))
                latest.pop(key, None)  # a re-run moves the step to the end
                latest[key] = {
                    name: step.get(name)
                    for name in ("command", "step", "status", "exit_code", "seconds")
                }
    return list(latest.values())


def _reports(listed: Sequence[Mapping[str, Any]], tier: str | None) -> list[dict[str, str]]:
    files = {item["path"] for item in listed if item.get("type") == "file"}
    rank = tier_rank(tier) if tier is not None else 0
    reports = []
    for name, path, needed_from in REPORTS:
        if path in files:
            status = "present"
        elif rank >= tier_rank(needed_from):
            status = "missing"
        else:
            status = "not required"
        reports.append({"name": name, "path": path, "status": status})
    return reports


def build(
    *,
    artifacts: Path,
    manifest: Mapping[str, Any],
    qa_summary: Mapping[str, Any],
    finished_at: str,
    e2e: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """``summary.json`` of the run in ``artifacts``: see the module docstring.

    ``e2e`` is the section the caller already got from ``e2e_section``, so the report shows the
    very summary the caller checked; without it the summary is read here.
    """
    invocations = [i for i in qa_summary.get("invocations", []) if isinstance(i, dict)]
    tier = _tier(invocations)
    listed = list_artifacts(artifacts)
    reports = _reports(listed, tier)
    e2e = dict(e2e_section(artifacts) if e2e is None else e2e)
    passed = qa_summary.get("passed") is True and e2e["status"] != "rejected"
    failed = e2e["status"] == "rejected" or any(
        item.get("exit_code") != 0 or item.get("interrupted") is not False for item in invocations
    )
    return {
        "report_version": REPORT_VERSION,
        "run_id": _run_id(manifest.get("run_id")),
        "commit": _checked(manifest.get("commit"), COMMIT_RE),
        "inputs_hash": _checked(manifest.get("inputs"), _HASH_RE),
        "tier": tier,
        "started_at": _checked(manifest.get("started_at"), _TIME_RE),
        "finished_at": finished_at,
        # ``in progress``: nothing failed yet, but no coverage gate ran after the last suite
        # (or, from tier P1, after a passed mutation gate).
        "result": "passed" if passed else "failed" if failed else "in progress",
        "passed": passed,
        "complete": all(report["status"] != "missing" for report in reports),
        "images": restore_images(manifest.get("images")),
        "steps": _latest_steps(invocations),
        "reports": reports,
        "e2e": e2e,
        "artifacts": listed,
    }


def _checked(value: object, pattern: re.Pattern[str]) -> str:
    return value if isinstance(value, str) and pattern.fullmatch(value) else UNKNOWN


def _run_id(value: object) -> str:
    try:
        return validate_run_id(value)
    except ReportError:
        return UNKNOWN


def render_markdown(report: Mapping[str, Any]) -> str:
    """A short human-readable view of ``summary.json``."""
    missing = [item["path"] for item in report["reports"] if item["status"] == "missing"]
    images = report["images"]
    lines = [
        f"# QA run {report['run_id']}",
        "",
        f"- Result: {report['result'].replace('failed', 'FAILED')}",
        f"- Reports: {'complete' if report['complete'] else 'missing ' + ', '.join(missing)}",
        f"- Commit: {report['commit']}",
        f"- Inputs hash: {report['inputs_hash']}",
        f"- Tier: {report['tier'] or 'none'}",
        f"- Started: {report['started_at']}, finished: {report['finished_at']}",
        f"- Images: {images['status']}"
        + (f" ({images['rejected']} entries rejected)" if images["rejected"] else ""),
    ]
    lines.extend(f"  - `{entry['reference']}` {entry['id']}" for entry in images["entries"])
    lines += ["", "## Steps", "", "| Step | Status | Exit | Seconds |", "|---|---|---|---|"]
    for step in report["steps"]:
        code = "-" if step["exit_code"] is None else step["exit_code"]
        lines.append(
            f"| {step['command']}/{step['step']} | {step['status']} | {code} | {step['seconds']} |"
        )
    lines += ["", "## Reports", "", "| Report | Path | Status |", "|---|---|---|"]
    lines.extend(
        f"| {item['name']} | `{item['path']}` | {item['status']} |" for item in report["reports"]
    )
    e2e = report["e2e"]
    scenarios = (e2e["summary"] or {}).get("scenarios", {})
    lines += ["", "## E2E", "", f"- Summary: {e2e['status']}, {len(scenarios)} scenarios"]
    lines.extend(f"  - {problem}" for problem in e2e["problems"])
    lines += [
        "",
        f"{len(report['artifacts'])} files in the run directory; sizes and SHA-256 in"
        f" `{SUMMARY_JSON}`.",
        "",
    ]
    return "\n".join(lines)


def write(
    *,
    artifacts: Path,
    manifest: Mapping[str, Any],
    qa_summary: Mapping[str, Any],
    finished_at: str,
    e2e: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Write ``summary.json`` and ``summary.md`` into ``artifacts``; return the report."""
    report = build(
        artifacts=artifacts,
        manifest=manifest,
        qa_summary=qa_summary,
        finished_at=finished_at,
        e2e=e2e,
    )
    text = json.dumps(report, ensure_ascii=False, indent=1) + "\n"
    (artifacts / SUMMARY_JSON).write_text(text, encoding="utf-8")
    (artifacts / SUMMARY_MD).write_text(render_markdown(report), encoding="utf-8")
    return report
