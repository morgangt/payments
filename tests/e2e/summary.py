"""The anonymised E2E summary in the run's artifacts (test plan §9.4, §9.7).

``$ARTIFACTS_DIR/e2e-summary.json`` (``artifacts/`` by default, next to ``cases.json``) holds
what the scenarios measured: counts, durations, the p50/p95 latency of the load sanity run and
the outcome of each SEC-10 part. It never holds payment or event IDs, keys, URLs or response
bodies.

qa checks the file before publishing it (``payments.tools.run_report.check_e2e_summary``, whose
docstring is the full rule set) and fails the command on any problem:

* top level: only ``project`` (``e2e-<8 hex>[-<word>]`` or ``""``), ``mode`` (``qa`` or
  ``host``), ``started_at`` and ``finished_at`` (ISO 8601), ``host`` (``cpus``, ``machine``) and
  ``scenarios``;
* scenario and field names: one or two ``/``-joined parts ``[a-z][a-z0-9_]*`` of at most 32
  characters, with no run of 4 or more digits, no run of 8 or more hex characters and no URL or
  host part (``http``, ``https``, ``www``, ``mailto``, ``com``, ``net``, ``org``, ``ru``,
  ``io``, split on ``_`` and ``/``);
* values: ``null``, booleans, integers below 10^9 in magnitude, finite floats below 10^6 with at
  most three decimals, case IDs (``OPS-12``), or a status word of the service or a test outcome
  (``succeeded``, ``not_ready``, ``passed``), alone or two joined by ``/``
  (``succeeded/delivered``); lists of up to 100 such scalars, or objects of the same kind, three
  levels at most.

Free text fails the run, so counts go in as objects keyed by status, never as a sentence, and
durations are rounded.
"""

from __future__ import annotations

import json
import math
import os
import platform
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from tests.e2e import client as api

FILE_NAME: Final = "e2e-summary.json"


def summary_path(env: Mapping[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    return Path(source.get("ARTIFACTS_DIR") or "artifacts") / FILE_NAME


def percentile(values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile: the smallest value with at least ``q`` % of values at or below.

    No interpolation, so the result is always one of the measured values.
    """
    if not values:
        raise ValueError("no values")
    if not 0 < q <= 100:
        raise ValueError(f"q must be in (0, 100], got {q}")
    ordered = sorted(values)
    rank = math.ceil(q / 100 * len(ordered))
    return ordered[rank - 1]


def latency_stats(seconds: Sequence[float]) -> dict[str, float | int]:
    """Count, p50, p95 and max, rounded to milliseconds."""
    return {
        "count": len(seconds),
        "p50_seconds": round(percentile(seconds, 50), 3),
        "p95_seconds": round(percentile(seconds, 95), 3),
        "max_seconds": round(max(seconds), 3),
    }


def burst_section(
    *,
    rows: Sequence[dict[str, Any]],
    outbox: Sequence[dict[str, Any]],
    dlq_messages: int | None,
    burst_seconds: float,
    span_seconds: float,
    deadline_seconds: float,
) -> dict[str, Any]:
    """What OPS-12 measured once every payment settled."""
    delivered = [row for row in rows if row["webhook_status"] == "delivered"]
    outcomes = Counter(row["status"] for row in rows)
    return {
        "settled": True,
        "burst_seconds": round(burst_seconds, 2),
        "settle_span_seconds": round(span_seconds, 1),
        "deadline_seconds": deadline_seconds,
        "outcomes": dict(sorted(outcomes.items())),
        "delivered": len(delivered),
        "dead_letter_rows": sum(row["kind"].endswith(".dead") for row in outbox),
        "unhandled_work_rows": len(api.stuck_rows(outbox)),
        "dlq_messages": dlq_messages,
        "created_to_delivered": latency_stats([row["latency"] for row in delivered])
        if delivered
        else None,
    }


def unsettled_section(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Where OPS-12 stood when the wait ran out: payments by status and delivery state."""
    return {"settled": False, "states": api.state_counts(rows)}


SEC10_PARTS: Final = ("hermetic", "internet")


@contextmanager
def sec10_part(summary: Summary, part: str) -> Iterator[None]:
    """Record how one SEC-10 part ended in the ``sec10`` section of the summary.

    ``hermetic`` is the part without the internet, ``internet`` the public-DNS part
    (``E2E_INTERNET=1``). The part is ``passed`` when the body completes and ``failed`` when
    anything escapes it (an assertion, a timeout, Ctrl-C); a part that did not run (deselected,
    left out by ``-k``, or its stand never came up) stays ``null``. Each part writes its own
    field, so the section is there whichever of them ran. Only the body counts: a fixture that
    fails in its teardown afterwards (removing the stand) leaves ``passed`` here, while pytest
    reports the error. In qa mode (``E2E_API_URL``) SEC-10 is deselected, so the summary has
    no ``sec10`` section at all.
    """
    if part not in SEC10_PARTS:
        raise ValueError(f"unknown SEC-10 part {part!r}")
    section = summary.scenario("sec10", {"case": "SEC-10"} | dict.fromkeys(SEC10_PARTS))
    section[part] = "failed"  # until the body completes
    yield
    section[part] = "passed"


class Summary:
    """Sections recorded by the scenarios, written once at the end of the session."""

    def __init__(self, path: Path, *, project: str) -> None:
        self.path = path
        self.data: dict[str, Any] = {
            "project": project,
            "started_at": _now(),
            "host": {"cpus": os.cpu_count(), "machine": platform.machine()},
            "scenarios": {},
        }

    def record(self, name: str, values: Mapping[str, Any]) -> None:
        self.data["scenarios"][name] = dict(values)

    def scenario(self, name: str, initial: Mapping[str, Any]) -> dict[str, Any]:
        """The section ``name`` to fill in place, created from ``initial`` on first use."""
        section: dict[str, Any] = self.data["scenarios"].setdefault(name, dict(initial))
        return section

    def write(self) -> Path:
        self.data["finished_at"] = _now()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        partial = self.path.with_suffix(".json.partial")
        partial.write_text(json.dumps(self.data, indent=1, sort_keys=True) + "\n", "utf-8")
        partial.replace(self.path)
        return self.path


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")
