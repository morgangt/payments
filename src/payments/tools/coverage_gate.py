"""Coverage gate over a combined ``coverage.json`` (test plan §9.1, §9.3, §9.4).

Thresholds (lines / branches, percent):

* every critical module on its own — 100 / 100 (tier P0 and above);
* the whole package, entry points and configuration included — ≥ 98 / ≥ 95 (P1);
* every other module with at least 20 statements — ≥ 90 / ≥ 85 (P1).

The two ratios ``covered_lines / num_statements`` and ``covered_branches / num_branches``
are checked separately and exactly: ``covered * 100 * d >= n * total`` for a threshold
``n/d``, with no floats and no rounding. A zero denominator means "not applicable" only for
a single file without that kind of element; for the package it is an error.

A critical module may not hide code from measurement: a coverage pragma anywhere in it fails
the gate, and every line that coverage reports as excluded must be explained by one of
coverage's built-in default exclusions in a place where it cannot hide a branch: a genuine
``if TYPE_CHECKING:`` block at module or class level, or a ``def``/``class`` whose whole body is
``...``, neither right after a compound statement, or a docstring with a line of only ``...``
(see ``default_exclusions``). Coverage drops every arc that lands on an excluded line, so
anything else (a custom pattern, ``...`` as the body of an ``if``, a block after a loop) could
report 100% for a path that never ran.

The critical set, modules the plan names but that do not exist yet, and the case IDs that
must keep at least one test live in ``coverage-gate.toml``. Thresholds are fixed here on
purpose: lowering them is a code change, not a configuration tweak.

Usage::

    python -m payments.tools.coverage_gate --coverage-json artifacts/coverage.json \\
        --tier P1 [--config coverage-gate.toml] [--cases-json artifacts/cases.json] [--strict]
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path, PurePosixPath
from typing import Any, Final, cast

from payments.tools.cases_report import TIERS, ReportError, read_case_tests, tier_rank


@dataclass(frozen=True, slots=True)
class Threshold:
    lines: Fraction
    branches: Fraction


CRITICAL: Final = Threshold(lines=Fraction(100), branches=Fraction(100))
PACKAGE: Final = Threshold(lines=Fraction(98), branches=Fraction(95))
MODULE: Final = Threshold(lines=Fraction(90), branches=Fraction(85))
MODULE_MIN_STATEMENTS: Final = 20
_FULL_TIER: Final = tier_rank("P1")
_CONFIG_KEYS: Final = frozenset({"package", "critical", "pending_critical", "required_cases"})
_COUNT_FIELDS: Final = (
    "num_statements",
    "covered_lines",
    "num_branches",
    "covered_branches",
    "excluded_lines",
)
# coverage.py's default exclusion pragma plus its partial-branch pragma.
_PRAGMA_RE: Final = re.compile(r"#\s*pragma[:\s]?\s*no\s*(?:cover|branch)", re.IGNORECASE)


class GateError(Exception):
    """Input that the gate cannot evaluate: unreadable, malformed or without branch data."""


@dataclass(frozen=True, slots=True)
class GateConfig:
    package: str
    critical: tuple[str, ...]
    pending_critical: tuple[str, ...] = ()
    required_cases: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Counts:
    num_statements: int
    covered_lines: int
    num_branches: int
    covered_branches: int
    excluded_lines: int = 0
    # Line numbers behind ``excluded_lines``; only meaningful for a single file.
    excluded: tuple[int, ...] = ()

    def __add__(self, other: Counts) -> Counts:
        return Counts(
            self.num_statements + other.num_statements,
            self.covered_lines + other.covered_lines,
            self.num_branches + other.num_branches,
            self.covered_branches + other.covered_branches,
            self.excluded_lines + other.excluded_lines,
        )


@dataclass(frozen=True, slots=True)
class Check:
    scope: str  # "critical" | "package" | "module"
    target: str
    metric: str  # "lines" | "branches"
    covered: int
    total: int
    threshold: Fraction
    status: str  # "pass" | "fail" | "n/a"


@dataclass(slots=True)
class GateResult:
    tier: str
    strict: bool
    checks: list[Check] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    pending: list[str] = field(default_factory=list)
    required_cases: dict[str, int] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.problems and all(check.status != "fail" for check in self.checks)


def meets(covered: int, total: int, threshold: Fraction) -> bool | None:
    """``covered / total >= threshold / 100`` in integers; ``None`` when ``total`` is zero."""
    if total == 0:
        return None
    return covered * 100 * threshold.denominator >= threshold.numerator * total


# A statement after one of these can be reached by several arcs (the false branch of an ``if``,
# the end of a loop, ``try``/``with`` exits). Coverage drops every arc that lands on an excluded
# line, so excluding the next statement would silently delete a branch of this one.
_COMPOUND: Final = (
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.Try,
    ast.TryStar,
    ast.With,
    ast.AsyncWith,
    ast.Match,
)
_STUB_SCOPES: Final = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
_TYPE_CHECKING_SCOPES: Final = (ast.Module, ast.ClassDef)


def _bound_names(node: ast.AST) -> list[str]:
    """Names that ``node`` binds in its scope; ``["*"]`` for a star import."""
    match node:
        case ast.Name(id=name, ctx=ast.Store() | ast.Del()):
            return [name]
        case ast.ImportFrom(names=aliases):  # ``import`` is handled by the caller
            return [alias.asname or alias.name for alias in aliases]
        case ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name) | ast.ClassDef(name=name):
            return [name]
        case ast.arg(arg=name):
            return [name]
        case ast.Global(names=names) | ast.Nonlocal(names=names):
            return list(names)
        case ast.ExceptHandler(name=str() as name):
            return [name]
        case ast.MatchAs(name=str() as name) | ast.MatchStar(name=str() as name):
            return [name]
        case ast.MatchMapping(rest=str() as name):
            return [name]
        case ast.TypeVar(name=name) | ast.ParamSpec(name=name) | ast.TypeVarTuple(name=name):
            return [name]
    return []


_SETTERS: Final = frozenset({"setattr", "delattr"})
# Built-ins that hand out a module namespace: what is done with it later cannot be followed.
_NAMESPACES: Final = frozenset({"globals", "locals", "vars"})
_MUTATORS: Final = frozenset({"update", "setdefault", "__setitem__", "__delitem__", "__ior__"})


def _patches_flag(node: ast.AST) -> bool:
    """Whether ``node`` may rebind the flag behind the module's back.

    That is a store to any ``*.TYPE_CHECKING`` attribute; ``setattr``/``delattr`` with the
    literal name ``TYPE_CHECKING`` or with a computed name (``"TYPE_" + "CHECKING"``); a keyword
    argument, dict key or subscript store with the literal name (as in
    ``builtins.__dict__["TYPE_CHECKING"] = True``); any call of ``globals()``, ``locals()`` or
    ``vars()``, whose namespace may be updated by any means later; and any change of
    ``sys.modules`` (a substitute ``typing``): an assignment, ``|=``, or ``update``,
    ``setdefault`` and the like.

    Still out of reach, among others: ``exec``/``eval`` and ``importlib``; dunder calls such as
    ``typing.__setattr__(...)``, ``typing.__dict__.__setitem__(...)`` or
    ``object.__setattr__(typing, ...)``; ``operator.setitem(sys.modules, ...)``; reaching
    ``sys.modules`` as ``getattr(sys, "modules")`` or through an alias (``m = sys.modules``);
    and aliases of a namespace obtained otherwise (``d = typing.__dict__``). Such code only gets
    in on purpose; code review keeps it out.
    """
    name: ast.expr | None = None
    match node:
        case ast.Attribute(attr="TYPE_CHECKING" | "modules", ctx=ast.Store() | ast.Del()):
            return True
        case ast.Subscript(value=ast.Attribute(attr="modules"), ctx=ast.Store() | ast.Del()):
            return True
        case ast.Subscript(slice=name, ctx=ast.Store() | ast.Del()):
            pass
        case ast.Call(func=ast.Name(id=func)) if func in _NAMESPACES:
            return True
        case ast.Call(func=ast.Attribute(value=ast.Attribute(attr="modules"), attr=method)):
            return method in _MUTATORS
        case ast.Call(func=ast.Name(id=func) | ast.Attribute(attr=func), args=args, keywords=kw):
            if any(keyword.arg == "TYPE_CHECKING" for keyword in kw):
                return True
            if func in _SETTERS and len(args) > 1:
                name = args[1]
                if not isinstance(name, ast.Constant):
                    return True
        case ast.Dict(keys=keys):
            return any(_is_flag_name(key) for key in keys)
    return _is_flag_name(name)


def _is_flag_name(node: ast.expr | None) -> bool:
    return isinstance(node, ast.Constant) and node.value == "TYPE_CHECKING"


def _trusted_flags(tree: ast.Module) -> frozenset[str]:
    """Spellings of the flag that really are ``typing.TYPE_CHECKING`` in this module.

    ``TYPE_CHECKING`` counts only when ``from typing import TYPE_CHECKING`` is its one kind of
    binding, ``typing.TYPE_CHECKING`` only when ``import typing`` is. Any other binding of the
    name (assignment, another import, a loop or ``with`` target, a parameter, ``global``, a star
    import) could make the block run, so the block is then treated as ordinary code. So does
    anything in the module that patches the flag by other means (``_patches_flag``): then
    neither spelling is trusted.

    The check sees one module only: code elsewhere that assigns ``module.TYPE_CHECKING`` or
    ``typing.TYPE_CHECKING`` at run time is out of its reach, as is a substitute ``typing``
    installed by another module. Code review has to keep such patches out of the code base.
    """
    trusted: dict[str, bool] = {}

    def mark(name: str, *, genuine: bool) -> None:
        trusted[name] = trusted.get(name, True) and genuine

    for node in ast.walk(tree):
        if _patches_flag(node):
            return frozenset()
        if isinstance(node, ast.ImportFrom) and node.module == "typing" and node.level == 0:
            for alias in node.names:
                name = alias.asname or alias.name
                genuine = alias.name == "TYPE_CHECKING" and name == "TYPE_CHECKING"
                mark(name, genuine=genuine)
            continue
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.asname or alias.name.split(".")[0]
                mark(name, genuine=alias.name == "typing" and name == "typing")
            continue
        for name in _bound_names(node):
            if name == "*":
                mark("TYPE_CHECKING", genuine=False)
                mark("typing", genuine=False)
            else:
                mark(name, genuine=False)
    flags = set()
    if trusted.get("TYPE_CHECKING"):
        flags.add("TYPE_CHECKING")
    if trusted.get("typing"):
        flags.add("typing.TYPE_CHECKING")
    return frozenset(flags)


def _flag(test: ast.expr) -> str | None:
    if isinstance(test, ast.Name):
        return test.id
    if isinstance(test, ast.Attribute) and isinstance(test.value, ast.Name):
        return f"{test.value.id}.{test.attr}"
    return None


def _is_ellipsis(node: ast.stmt) -> bool:
    return (
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and node.value.value is Ellipsis
    )


def _is_docstring(node: ast.stmt) -> bool:
    return (
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
    )


def _is_stub(node: ast.stmt) -> bool:
    """A ``def`` or ``class`` whose whole body is a single ``...``, after an optional docstring."""
    if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return False
    body = node.body[1:] if _is_docstring(node.body[0]) else node.body
    return len(body) == 1 and _is_ellipsis(body[0])


def _span(node: ast.stmt, first: int | None = None) -> range:
    return range(node.lineno if first is None else first, (node.end_lineno or node.lineno) + 1)


def default_exclusions(source: str) -> frozenset[int]:
    """Lines that coverage's default exclusion regexes may legitimately report as excluded.

    Coverage drops every arc that lands on an excluded line, so an exclusion is harmless only
    where no branch can land on it. Accepted are:

    * ``if TYPE_CHECKING:`` / ``if typing.TYPE_CHECKING:`` with its body (not the ``else``
      branch, which coverage measures), at module or class level, when the flag is genuinely
      ``typing.TYPE_CHECKING`` (see ``_trusted_flags``);
    * a ``def`` or ``class`` whose whole body is ``...`` (a stub), with decorators and signature,
      at module, class or function level;
    * the docstring of a module, class or function: a line of it that is only ``...`` makes
      coverage exclude the whole string, which is the first statement of its scope, so no
      branch can land on it;
    * blank and comment-only lines, which the regexes' leading ``^\\s*`` drags in.

    The first two kinds must not follow a compound statement (``if``, loops, ``try``, ``with``,
    ``match``), whose exits would land on them. A ``...`` among other statements or as the body
    of ``if``/``for``/``while``/``else``/``except`` is never accepted: it would hide a branch.
    Raises ``SyntaxError`` for unparsable source.
    """
    tree = ast.parse(source)
    lines = source.splitlines()
    flags = _trusted_flags(tree)
    allowed = {
        number
        for number, text in enumerate(lines, start=1)
        if not text.strip() or text.lstrip().startswith("#")
    }
    allowed.add(len(lines) + 1)  # the empty "line" after the final newline
    for scope in ast.walk(tree):
        if not isinstance(scope, _STUB_SCOPES):
            continue
        if scope.body and _is_docstring(scope.body[0]):
            allowed.update(_span(scope.body[0]))
        for index, node in enumerate(scope.body):
            if index and isinstance(scope.body[index - 1], _COMPOUND):
                continue
            if (
                isinstance(scope, _TYPE_CHECKING_SCOPES)
                and isinstance(node, ast.If)
                and _flag(node.test) in flags
                and lines[node.lineno - 1].lstrip().startswith("if ")
            ):
                allowed.update(range(node.lineno, _span(node.body[-1]).stop))
            elif _is_stub(node):
                decorated = cast("ast.FunctionDef | ast.ClassDef", node).decorator_list
                first = min([node.lineno, *(item.lineno for item in decorated)])
                allowed.update(_span(node, first))
    return frozenset(allowed)


def hidden_lines(source: str, counts: Counts) -> list[int] | None:
    """Excluded lines that no default exclusion explains; ``None`` when that is unknowable.

    Unknowable means the report gave a count without the matching list of line numbers, or the
    source does not parse; the caller treats both as a failure.
    """
    if len(counts.excluded) != counts.excluded_lines:
        return None
    try:
        allowed = default_exclusions(source)
    except SyntaxError:
        return None
    return sorted(set(counts.excluded) - allowed)


def _is_relative_posix(value: str) -> bool:
    path = PurePosixPath(value)
    return (
        value not in ("", ".")
        and "\\" not in value
        and not path.is_absolute()
        and ".." not in path.parts
        and path.as_posix() == value
    )


def _module_path(value: str, package: str, source: str) -> str:
    """A repository-relative POSIX path to a ``.py`` file inside the package."""
    if (
        not _is_relative_posix(value)
        or PurePosixPath(value).suffix != ".py"
        or not value.startswith(f"{package}/")
    ):
        raise GateError(f"{source}: {value!r} is not a .py path inside {package}")
    return value


def _string_list(data: Mapping[str, Any], key: str) -> list[str]:
    value = data.get(key, [])
    if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
        raise GateError(f"config: '{key}' must be a list of non-empty strings")
    if len(set(value)) != len(value):
        raise GateError(f"config: '{key}' has duplicates")
    return value


def parse_config(data: Mapping[str, Any]) -> GateConfig:
    """Validate the TOML table; unknown keys are rejected so that a typo cannot hide a list."""
    unknown = sorted(set(data) - _CONFIG_KEYS)
    if unknown:
        raise GateError(f"config: unknown keys {', '.join(unknown)}")
    package = data.get("package")
    if not isinstance(package, str) or not _is_relative_posix(package):
        raise GateError("config: 'package' must be a relative POSIX directory")
    critical = tuple(
        _module_path(item, package, "critical") for item in _string_list(data, "critical")
    )
    if not critical:
        raise GateError("config: 'critical' must list at least one module")
    pending = tuple(
        _module_path(item, package, "pending_critical")
        for item in _string_list(data, "pending_critical")
    )
    overlap = sorted(set(critical) & set(pending))
    if overlap:
        raise GateError(f"config: listed as both critical and pending: {', '.join(overlap)}")
    cases = tuple(_string_list(data, "required_cases"))
    return GateConfig(package, critical, pending, cases)


def load_config(path: Path) -> GateConfig:
    try:
        with path.open("rb") as stream:
            return parse_config(tomllib.load(stream))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise GateError(f"{path}: cannot read config ({exc.__class__.__name__})") from exc


def _normalize(name: str, root: Path) -> str:
    path = Path(name)
    if path.is_absolute():
        try:
            path = path.relative_to(root.resolve())
        except ValueError:
            return path.as_posix()
    return path.as_posix()


def parse_coverage(data: object, root: Path) -> dict[str, Counts]:
    """Per-file counts from a ``coverage json`` report that was collected with branches."""
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        raise GateError("coverage: expected a coverage.py JSON report with 'files'")
    meta = data.get("meta")
    if not isinstance(meta, dict) or meta.get("branch_coverage") is not True:
        raise GateError("coverage: branch data is missing (collect with branch = true)")
    if not data["files"]:
        raise GateError("coverage: the report is empty")
    files: dict[str, Counts] = {}
    for name, entry in data["files"].items():
        summary = entry.get("summary") if isinstance(entry, dict) else None
        if not isinstance(summary, dict):
            raise GateError(f"coverage: {name} has no summary")
        if "num_branches" not in summary or "covered_branches" not in summary:
            raise GateError(f"coverage: {name} has no branch data")
        values: list[int] = []
        for key in _COUNT_FIELDS:
            value = summary.get(key)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise GateError(f"coverage: {name} has an invalid {key}")
            values.append(value)
        excluded = entry.get("excluded_lines", [])
        if not isinstance(excluded, list) or not all(
            isinstance(line, int) and not isinstance(line, bool) and line > 0 for line in excluded
        ):
            raise GateError(f"coverage: {name} has an invalid excluded_lines list")
        statements, covered_lines, branches, covered_branches, excluded_count = values
        counts = Counts(
            statements,
            covered_lines,
            branches,
            covered_branches,
            excluded_count,
            tuple(sorted(set(excluded))),
        )
        if (
            counts.covered_lines > counts.num_statements
            or counts.covered_branches > counts.num_branches
        ):
            raise GateError(f"coverage: {name} covers more than it has")
        path = _normalize(name, root)
        if path in files:
            raise GateError(f"coverage: {path} appears twice")
        files[path] = counts
    return files


def load_coverage(path: Path, root: Path) -> dict[str, Counts]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise GateError(f"{path}: cannot read JSON ({exc.__class__.__name__})") from exc
    return parse_coverage(data, root)


def _checks(scope: str, target: str, counts: Counts, threshold: Threshold) -> list[Check]:
    result: list[Check] = []
    for metric, covered, total, required in (
        ("lines", counts.covered_lines, counts.num_statements, threshold.lines),
        ("branches", counts.covered_branches, counts.num_branches, threshold.branches),
    ):
        verdict = meets(covered, total, required)
        status = "n/a" if verdict is None else "pass" if verdict else "fail"
        result.append(Check(scope, target, metric, covered, total, required, status))
    return result


def evaluate(
    config: GateConfig,
    files: Mapping[str, Counts],
    tier: str,
    root: Path,
    case_tests: Mapping[str, int] | None,
    *,
    strict: bool = False,
) -> GateResult:
    """Apply the thresholds of ``tier`` and the required-test check; never raises on data."""
    result = GateResult(tier=tier, strict=strict)
    prefix = f"{config.package}/"
    package_files = {path: counts for path, counts in files.items() if path.startswith(prefix)}
    if not package_files:
        result.problems.append(f"no measured files under {config.package}")

    critical = list(config.critical)
    for path in config.pending_critical:
        if (root / path).is_file():
            critical.append(path)
            continue
        result.pending.append(path)
        if strict:
            result.problems.append(f"pending critical module is not implemented: {path}")

    for path in critical:
        if not (root / path).is_file():
            result.problems.append(f"critical module is missing: {path}")
            continue
        source = (root / path).read_text(encoding="utf-8", errors="replace")
        if _PRAGMA_RE.search(source):
            result.problems.append(f"critical module uses a coverage pragma: {path}")
        if path not in package_files:
            result.problems.append(f"critical module is not in the coverage report: {path}")
        elif package_files[path].num_statements == 0:
            result.problems.append(f"critical module has no statements: {path}")
        else:
            counts = package_files[path]
            hidden = hidden_lines(source, counts) if counts.excluded_lines else []
            if hidden is None:
                result.problems.append(f"critical module has excluded lines: {path}")
            elif hidden:
                listed = ", ".join(map(str, hidden))
                result.problems.append(
                    f"critical module has excluded lines: {path} (lines {listed})"
                )
            result.checks.extend(_checks("critical", path, package_files[path], CRITICAL))

    # A module that was never imported is absent from the report unless coverage was told
    # about the source tree; without this check it would silently not count at all.
    package_dir = root / config.package
    for module in sorted(package_dir.rglob("*.py")):
        name = module.relative_to(root).as_posix()
        if name not in package_files and name not in critical:
            result.problems.append(f"not measured: {name}")

    if tier_rank(tier) >= _FULL_TIER and package_files:
        total = sum(package_files.values(), Counts(0, 0, 0, 0))
        if total.num_statements == 0 or total.num_branches == 0:
            result.problems.append(f"{config.package} has no statements or no branches")
        else:
            result.checks.extend(_checks("package", config.package, total, PACKAGE))
        for path, counts in sorted(package_files.items()):
            if path not in critical and counts.num_statements >= MODULE_MIN_STATEMENTS:
                result.checks.extend(_checks("module", path, counts, MODULE))

    if config.required_cases:
        if case_tests is None:
            result.problems.append("cases report is missing; required tests cannot be checked")
        else:
            for case_id in config.required_cases:
                count = case_tests.get(case_id)
                if count is None:
                    result.problems.append(f"required case {case_id} is not in the cases report")
                    continue
                result.required_cases[case_id] = count
                if count == 0:
                    result.problems.append(f"required case {case_id} has no passed tests")
    return result


def _percent(covered: int, total: int) -> str:
    """Rounded *down* to 0.01 so that 99.999% never prints as 100.00%."""
    if total == 0:
        return "-"
    hundredths = covered * 10000 // total
    return f"{hundredths // 100}.{hundredths % 100:02d}%"


def render_table(result: GateResult) -> str:
    rows = [("scope", "metric", "covered/total", "percent", "required", "result", "target")]
    rows.extend(
        (
            check.scope,
            check.metric,
            f"{check.covered}/{check.total}",
            _percent(check.covered, check.total),
            f">={check.threshold}%",
            check.status.upper(),
            check.target,
        )
        for check in result.checks
    )
    widths = [max(len(row[index]) for row in rows) for index in range(len(rows[0]) - 1)]
    lines = [
        "  ".join([*(cell.ljust(width) for cell, width in zip(row, widths, strict=False)), row[-1]])
        for row in rows
    ]
    lines.extend(f"pending critical module: {path}" for path in result.pending)
    lines.extend(f"problem: {problem}" for problem in result.problems)
    lines.append(f"coverage gate {result.tier}: {'PASSED' if result.passed else 'FAILED'}")
    return "\n".join(lines)


def to_json(result: GateResult) -> dict[str, Any]:
    return {
        "tier": result.tier,
        "strict": result.strict,
        "passed": result.passed,
        "checks": [
            {
                "scope": check.scope,
                "target": check.target,
                "metric": check.metric,
                "covered": check.covered,
                "total": check.total,
                "threshold": str(check.threshold),
                "status": check.status,
            }
            for check in result.checks
        ],
        "problems": list(result.problems),
        "pending_critical": list(result.pending),
        "required_cases": dict(result.required_cases),
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m payments.tools.coverage_gate",
        description="Check coverage thresholds of test plan §9.1 and required test groups.",
    )
    parser.add_argument("--coverage-json", type=Path, default=Path("artifacts/coverage.json"))
    parser.add_argument("--tier", choices=TIERS, required=True)
    parser.add_argument("--config", type=Path, default=Path("coverage-gate.toml"))
    parser.add_argument("--cases-json", type=Path, default=Path("artifacts/cases.json"))
    parser.add_argument("--out", type=Path, default=Path("artifacts/coverage-gate.json"))
    parser.add_argument(
        "--strict", action="store_true", help="fail while a pending critical module is absent"
    )
    return parser


def _write(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        config = load_config(args.config)
        root = args.config.resolve().parent
        files = load_coverage(args.coverage_json, root)
        case_tests = read_case_tests(args.cases_json) if args.cases_json.is_file() else None
    except (GateError, ReportError) as exc:
        print(f"coverage-gate: error: {exc}", file=sys.stderr)
        _write(args.out, {"tier": args.tier, "passed": False, "error": str(exc)})
        return 1
    result = evaluate(config, files, args.tier, root, case_tests, strict=args.strict)
    _write(args.out, to_json(result))
    print(render_table(result))
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
