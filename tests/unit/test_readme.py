"""README.md for the reviewer (spec §10; implementation plan 7.1, 7.5).

``tools/clean_clone_check.sh`` runs the blocks marked ``<!-- clean-clone -->`` literally on a
fresh clone. These tests keep that contract honest without Docker: the marked blocks are found
the same way by Python and by the script, every ``docker compose`` call names compose files,
profiles, services, ``qa`` commands and Python modules that exist, every repository path
exists, and a marked block uses only variables and functions defined before it. The Python
signature check shown in the README is executed against Appendix B.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml

from payments.tools import cases_report
from payments.tools.qa import COMMANDS as QA_COMMANDS
from tests.vectors import APPENDIX_B

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
README = ROOT / "README.md"
SCRIPT = ROOT / "tools" / "clean_clone_check.sh"
MATRIX = ROOT / "tests" / "matrix.json"
MARKERS = {"<!-- clean-clone -->": "strict", "<!-- clean-clone: keep-going -->": "keep-going"}
# Variables the script (or the shell) provides to the blocks.
PROVIDED = frozenset({"HOME", "PATH", "PWD", "RANDOM", "COMPOSE_PROJECT_NAME", "IMAGE_TAG"})
# docker compose options that take a value, global and per command.
VALUE_OPTIONS = frozenset(
    {"-f", "--file", "-p", "--project-name", "--profile", "--entrypoint", "--tail", "--since"}
    | {"--format", "-e", "--env", "-u", "--user", "-w", "--workdir", "--timeout", "-t"}
)
REPO_PATH = re.compile(
    r"(?<![\w/.~-])((?:tools|src|contracts|docs|mock|migrations)/[\w./-]*[\w/]"
    r"|compose(?:\.[\w-]+)?\.yaml)(?![\w/.-])"
)


@dataclass(frozen=True)
class Block:
    mode: str  # strict, keep-going or "" for an unmarked block
    line: int  # 1-based line of the opening fence
    lines: tuple[str, ...]


def bash_blocks(text: str) -> list[Block]:
    """Every ```bash block, with the clean-clone marker of the line right before it."""
    blocks: list[Block] = []
    lines = text.splitlines()
    index = 0
    while index < len(lines):
        if lines[index].strip() == "```bash":
            indent = lines[index][: len(lines[index]) - len(lines[index].lstrip())]
            previous = lines[index - 1] if index else ""
            body: list[str] = []
            end = index + 1
            while lines[end].strip() != "```":
                body.append(lines[end].removeprefix(indent))
                end += 1
            blocks.append(Block(MARKERS.get(previous, ""), index + 1, tuple(body)))
            index = end
        index += 1
    return blocks


def marked() -> list[Block]:
    return [block for block in bash_blocks(README.read_text(encoding="utf-8")) if block.mode]


def logical_lines(block: Block) -> Iterator[str]:
    """Lines with continuations joined; heredoc bodies (Python fed to a container) skipped."""
    pending = ""
    heredoc: str | None = None
    for raw in block.lines:
        if heredoc is not None:
            if raw.strip() == heredoc:
                heredoc = None
            continue
        line = pending + raw
        if line.endswith("\\"):
            pending = line[:-1]
            continue
        if not _balanced(re.sub(r"<<'\w+'", "", line)):  # a quoted string goes on
            pending = line + "\n"
            continue
        pending = ""
        found = re.search(r"<<'(\w+)'", line)
        if found:
            heredoc = found.group(1)
        yield line
    if pending:
        yield pending


def _balanced(text: str) -> bool:
    """Whether every quote and ``$(`` of a bash line is closed (enough of bash for README)."""
    stack: list[str] = []  # "'", '"' or "(" for a command substitution
    index = 0
    while index < len(text):
        char = text[index]
        top = stack[-1] if stack else ""
        if top == "'":
            if char == "'":
                stack.pop()
        elif char == "\\":
            index += 1
        elif top == '"' and char == '"':
            stack.pop()
        elif char == "$" and text[index + 1 : index + 2] == "(":
            stack.append("(")
            index += 1
        elif top == "(" and char == ")":
            stack.pop()
        elif top != '"' and char in "'\"":
            stack.append(char)
        index += 1
    return not stack


def _command_end(text: str) -> int:
    """Index where the simple command at the start of ``text`` ends: an unquoted ``|``, ``;``,
    ``&`` or a ``)`` closing the enclosing substitution, or a comment."""
    quote = ""
    depth = 0
    for index, char in enumerate(text):
        if quote:
            if char == quote:
                quote = ""
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            if depth == 0:
                return index
            depth -= 1
        elif char in "|;&" or (char == "#" and (index == 0 or text[index - 1].isspace())):
            return index
    return len(text)


def compose_calls(line: str) -> Iterator[list[str]]:
    """Each ``docker compose ...`` in a line, also inside ``$(...)``, as shell words."""
    for match in re.finditer(r"docker compose\b", line):
        rest = line[match.end() :]
        yield shlex.split(rest[: _command_end(rest)])


def _load_compose(files: list[str]) -> dict[str, Any]:
    services: dict[str, Any] = {}
    for name in files:
        data = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
        for service, spec in (data.get("services") or {}).items():
            services.setdefault(service, {}).update(spec or {})
    return services


def check_compose_call(words: list[str]) -> list[str]:
    """Problems of one ``docker compose`` call; an empty list when it is sound."""
    problems: list[str] = []
    files: list[str] = []
    profiles: list[str] = []
    index = 0
    while index < len(words) and words[index].startswith("-"):
        option = words[index]
        if option in VALUE_OPTIONS:
            index += 1
            if option in {"-f", "--file"}:
                files.append(words[index])
            if option == "--profile":
                profiles.append(words[index])
        index += 1
    if index == len(words):
        return [f"no command in docker compose {' '.join(words)}"]
    problems += [f"missing compose file {name}" for name in files if not (ROOT / name).is_file()]
    if problems:
        return problems
    services = _load_compose(files or ["compose.yaml"])
    known_profiles = {p for spec in services.values() for p in spec.get("profiles", [])}
    problems += [f"unknown profile {p}" for p in profiles if p not in known_profiles]
    command, args = words[index], words[index + 1 :]
    positional: list[str] = []
    entrypoint = None
    skip = False
    for position, arg in enumerate(args):
        if skip:
            skip = False
            continue
        if arg.startswith("-"):
            if arg in VALUE_OPTIONS:
                skip = True
                if arg == "--entrypoint":
                    entrypoint = args[position + 1]
            continue
        positional = args[position:]
        break
    if command in {"run", "exec"}:
        if not positional or positional[0] not in services:
            problems.append(f"{command}: unknown service {positional[:1]}")
            return problems
        service, rest = positional[0], positional[1:]
        if service == "qa" and entrypoint is None and (not rest or rest[0] not in QA_COMMANDS):
            problems.append(f"qa: unknown command {rest[:1]}")
        if len(rest) >= 3 and rest[0] == "python" and rest[1] == "-m":
            module = rest[2].replace(".", "/")
            if not any(
                (ROOT / base / f"{module}{suffix}").exists()
                for base in ("src", "mock")
                for suffix in (".py", "/__main__.py")
            ):
                problems.append(f"no module {rest[2]}")
    elif command in {"up", "logs", "build", "stop", "start", "restart"}:
        problems += [f"{command}: unknown service {s}" for s in positional if s not in services]
    elif command not in {"down", "ps", "config"}:
        problems.append(f"unexpected docker compose command {command}")
    return problems


def repo_paths(line: str) -> Iterator[str]:
    """Repository paths a command names (``tools/...``, ``compose.test.yaml``, ...)."""
    code = line.split(" # ", 1)[0]
    yield from REPO_PATH.findall(code)


# --- the marked blocks ---------------------------------------------------------------------


def test_readme_marks_the_reviewer_path_for_the_clean_clone_check() -> None:
    blocks = marked()
    assert blocks, "no clean-clone block"
    text = "\n".join(line for block in blocks for line in block.lines)
    # Bootstrap and start, the API key, a payment with its ID, and the QA run with reports.
    for needle in (
        "compose.bootstrap.yaml run --build --rm bootstrap",
        "--profile demo up --build -d --wait",
        "run --rm --no-deps smoke",
        "/run/secrets/api_key",
        "PAYMENT_ID=",
        "qa check",
        "qa coverage-gate",
        "down -v --remove-orphans",
    ):
        assert needle in text, needle
    assert blocks[-1].mode == "keep-going", "the QA run comes last and does not stop on a failure"
    assert all(block.mode == "strict" for block in blocks[:-1])


def test_script_extracts_the_same_blocks() -> None:
    result = subprocess.run(
        ["bash", str(SCRIPT), "--print-blocks", str(README)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    expected: list[str] = []
    for number, block in enumerate(marked(), start=1):
        expected.append(f"cc_block {number} {block.mode} {block.line}")
        expected.extend(block.lines)
        expected.append("cc_block_end")
    assert result.stdout.splitlines() == expected


@pytest.mark.parametrize("block", marked(), ids=lambda block: f"line{block.line}")
def test_marked_block_references_only_what_exists(block: Block) -> None:
    problems: list[str] = []
    for line in logical_lines(block):
        for call in compose_calls(line):
            problems += check_compose_call(call)
        problems += [f"missing path {p}" for p in repo_paths(line) if not (ROOT / p).exists()]
    assert problems == []


def test_marked_blocks_use_only_what_is_defined_before() -> None:
    """The script runs them in one bash with ``set -u``: an unset name is a failure."""
    defined = set(PROVIDED)
    functions: set[str] = set()
    problems: list[str] = []
    for block in marked():
        for line in logical_lines(block):
            code = re.sub(r"'[^']*'", "''", line.split(" # ", 1)[0])
            for match in re.finditer(r"\$\{?([A-Za-z_]\w*)(:-)?", code):
                name, default = match.group(1), match.group(2)
                if name not in defined and not default:
                    problems.append(f"README.md block at {block.line}: ${name} is not set")
            first = code.split()[0] if code.split() else ""
            problems += [
                f"README.md block at {block.line}: {name} is not defined"
                for name in re.findall(r"(?:^|\$\(|\|\s*)(api)\b(?!\(\))", code)
                if name not in functions
            ]
            for match in re.finditer(r"(?:^|export )([A-Za-z_]\w*)=", code):
                defined.add(match.group(1))
            for match in re.finditer(r"^for ([A-Za-z_]\w*) in", code):
                defined.add(match.group(1))
            if re.match(r"^\w+\(\) \{", code):
                functions.add(first.removesuffix("()"))
    assert problems == []


def test_every_bash_block_names_existing_files_and_services() -> None:
    problems: list[str] = []
    for block in bash_blocks(README.read_text(encoding="utf-8")):
        for line in logical_lines(block):
            for call in compose_calls(line):
                problems += [f"line {block.line}: {p}" for p in check_compose_call(call)]
            problems += [
                f"line {block.line}: missing {p}"
                for p in repo_paths(line)
                if not (ROOT / p).exists()
            ]
    assert problems == []


def test_tier_line_is_marked_for_the_final_update() -> None:
    text = README.read_text(encoding="utf-8")
    assert re.search(r"<!-- tier: .+ -->\n\*\*Достигнутый тир: ", text)


# --- the symlink guards before bootstrap -----------------------------------------------------

# Inside the container the mount is already the symlink's target, which bootstrap would hand to
# uid 10001; so the host refuses a link first. An `if`, not `test ! -L ... && docker ...`: a
# failed command before the last `&&` neither stops `bash -e` nor fires the ERR trap of a
# keep-going block, so bootstrap would be skipped without a word.
QA_GUARD = (
    "if test ! -L artifacts && test ! -L .secrets-test; then",
    "else",
    "    echo 'artifacts or .secrets-test is a symbolic link: bootstrap-test not run' >&2; false",
    "fi",
)
SECRETS_GUARD = (
    "if test ! -L .secrets; then",
    "else",
    "    echo '.secrets is a symbolic link: bootstrap not run' >&2; false",
    "fi",
)


def _spec_qa_block() -> list[str]:
    """The commands of spec §8.3 for the run in a separate project, as the spec lists them."""
    text = (ROOT / "docs" / "payments-spec-v1.2.md").read_text(encoding="utf-8")
    section = text.split("\n### 8.3.", 1)[1].split("\n### ", 1)[0]
    (block,) = [b for b in bash_blocks(section) if any("QA_PROJECT" in s for s in b.lines)]
    return list(block.lines)


def _guarded(command: str, guard: tuple[str, ...]) -> list[str]:
    return [guard[0], f"    {command}", *guard[1:]]


def test_the_qa_block_is_spec_8_3_word_for_word_behind_the_symlink_guard() -> None:
    spec = _spec_qa_block()
    (at,) = [i for i, line in enumerate(spec) if "--rm bootstrap-test" in line]
    assert list(marked()[-1].lines) == [*spec[:at], *_guarded(spec[at], QA_GUARD), *spec[at + 1 :]]


def test_every_bootstrap_in_the_readme_runs_behind_the_symlink_guard() -> None:
    guards = {"bootstrap": SECRETS_GUARD, "bootstrap-test": QA_GUARD}
    found = 0
    for block in bash_blocks(README.read_text(encoding="utf-8")):
        lines = list(block.lines)
        for index, line in enumerate(lines):
            run = re.search(
                r"compose\.bootstrap\.yaml run --build --rm (bootstrap(?:-test)?)\b", line
            )
            if run is None:
                continue
            found += 1
            command = line.strip()
            assert lines[index - 1 : index + 4] == _guarded(command, guards[run.group(1)]), (
                f"README.md block at line {block.line}"
            )
    assert found == 3  # the reviewer's start, the host requirements, the QA run


def _run_guard(tmp_path: Path, block: Block, links: tuple[str, ...]) -> tuple[int, str, str]:
    """The block up to its guard's ``fi`` in the clean-clone runner's shell, ``docker`` stubbed,
    in a directory where ``links`` are symlinks: exit code, docker calls, recorded failures."""
    for name in links:
        (tmp_path / f"{name}-target").mkdir()
        (tmp_path / name).symlink_to(tmp_path / f"{name}-target")
    prelude = re.search(
        r"cat <<'PRELUDE'\n(.*?)\nPRELUDE\n", SCRIPT.read_text(encoding="utf-8"), re.DOTALL
    )
    assert prelude is not None
    lines = list(block.lines)
    body = lines[: lines.index("fi") + 1]
    calls, failures = tmp_path / "calls", tmp_path / "failures"
    calls.touch()
    failures.touch()
    runner = "\n".join(
        [
            prelude.group(1),
            'docker() { printf "%s\\n" "$*" >>"$CALLS"; }',
            f"cc_block 1 {block.mode} {block.line}",
            *body,
            "cc_block_end",
        ]
    )
    result = subprocess.run(
        ["bash", "--noprofile", "--norc", "-c", runner],
        cwd=tmp_path,
        env={"PATH": os.environ["PATH"], "CALLS": str(calls), "CC_FAILURES": str(failures)},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    return (
        result.returncode,
        calls.read_text(encoding="utf-8"),
        failures.read_text(encoding="utf-8"),
    )


@pytest.mark.parametrize(
    ("which", "links"),
    [
        (0, (".secrets",)),
        (-1, ("artifacts",)),
        (-1, (".secrets-test",)),
        (-1, ("artifacts", ".secrets-test")),
    ],
)
def test_a_symlink_stops_bootstrap_and_fails_the_block_visibly(
    tmp_path: Path, which: int, links: tuple[str, ...]
) -> None:
    block = marked()[which]
    code, calls, failures = _run_guard(tmp_path, block, links)
    assert calls == ""  # bootstrap never ran on the link's target
    if block.mode == "strict":
        assert code != 0  # bash -e stops the run
    else:
        assert code == 0  # the block goes on, with the failure recorded
        assert failures.startswith("block 1 (keep-going, "), failures


@pytest.mark.parametrize(("which", "service"), [(0, "bootstrap"), (-1, "bootstrap-test")])
def test_without_a_symlink_bootstrap_runs_and_nothing_fails(
    tmp_path: Path, which: int, service: str
) -> None:
    code, calls, failures = _run_guard(tmp_path, marked()[which], ())
    assert (code, failures) == (0, "")
    assert calls == f"compose -f compose.bootstrap.yaml run --build --rm {service}\n"


# --- the parsers themselves ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("words", "problem"),
    [
        (["-f", "compose.nope.yaml", "up"], "missing compose file"),
        (["--profile", "nope", "up"], "unknown profile"),
        (["exec", "-T", "nope", "cat"], "unknown service"),
        (["-f", "compose.test.yaml", "run", "--rm", "qa", "lint"], "qa: unknown command"),
        (["exec", "consumer", "python", "-m", "payments.tools.nope"], "no module"),
        (["up", "-d", "nope"], "unknown service"),
        (["frobnicate"], "unexpected docker compose command"),
        (["--profile", "demo"], "no command"),
    ],
)
def test_compose_check_finds_problems(words: list[str], problem: str) -> None:
    assert any(problem in found for found in check_compose_call(words))


@pytest.mark.parametrize(
    "words",
    [
        ["--profile", "demo", "up", "--build", "-d", "--wait"],
        ["-f", "compose.test.yaml", "run", "--rm", "--no-deps", "qa", "coverage-gate"],
        ["-p", "x", "-f", "compose.test.yaml", "up", "-d", "--wait", "api", "consumer"],
        ["exec", "consumer", "python", "-m", "payments.tools.diag", "--payment", "x"],
        ["exec", "webhook-mock", "python", "-m", "webhook_mock.cli", "stats"],
        ["-f", "compose.test.yaml", "run", "--rm", "--entrypoint", "find", "qa", "/app"],
        ["logs", "--tail", "100", "consumer"],
        ["ps", "-a", "--format", "table {{.Service}}"],
    ],
)
def test_compose_check_accepts_sound_calls(words: list[str]) -> None:
    assert check_compose_call(words) == []


def test_compose_calls_inside_command_substitution() -> None:
    line = 'KEY="$(docker compose exec -T api cat /run/secrets/api_key)"; docker compose ps'
    assert list(compose_calls(line)) == [
        ["exec", "-T", "api", "cat", "/run/secrets/api_key"],
        ["ps"],
    ]


def test_logical_lines_join_continuations_and_skip_heredocs() -> None:
    block = Block("strict", 1, ("a \\", "  b", "x <<'PY'", "import os", "PY", "c"))
    assert list(logical_lines(block)) == ["a   b", "x <<'PY'", "c"]


def test_indented_blocks_and_markers_are_found() -> None:
    text = (
        "<!-- clean-clone -->\n```bash\necho 1\n```\n\n1. step\n\n   ```bash\n   echo 2\n   ```\n"
    )
    assert bash_blocks(text) == [Block("strict", 2, ("echo 1",)), Block("", 8, ("echo 2",))]


# --- the script refuses a broken README ----------------------------------------------------


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("<!-- clean-clone -->\n```sh\nls\n```\n", "must be followed by a ```bash fence"),
        ("<!-- clean-clone -->\n\n```bash\nls\n```\n", "must be followed by a ```bash fence"),
        ("<!-- clean-clone -->\n```bash\nls\n", "unterminated"),
        ("<!-- clean-clone: later -->\n```bash\nls\n```\n", "unknown clean-clone marker"),
        ("```bash\nls\n```\n", "no clean-clone block"),
        ("text\n<!-- clean-clone -->\n", "marker at the end"),
    ],
)
def test_print_blocks_refuses_a_broken_readme(tmp_path: Path, text: str, message: str) -> None:
    readme = tmp_path / "README.md"
    readme.write_text(text, encoding="utf-8")
    result = subprocess.run(
        ["bash", str(SCRIPT), "--print-blocks", str(readme)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 2
    assert message in result.stderr


# --- the signature snippet -----------------------------------------------------------------


def _python_snippet() -> str:
    text = README.read_text(encoding="utf-8")
    snippets = re.findall(r"^( *)```python\n(.*?)^\1```", text, flags=re.MULTILINE | re.DOTALL)
    verifiers = [
        "\n".join(line.removeprefix(indent) for line in body.splitlines())
        for indent, body in snippets
        if "def verify(" in body
    ]
    assert len(verifiers) == 1
    return verifiers[0]


def test_readme_signature_snippet_accepts_appendix_b(monkeypatch: pytest.MonkeyPatch) -> None:
    b2 = APPENDIX_B["b2"]
    namespace: dict[str, Any] = {}
    exec(compile(_python_snippet(), "README.md", "exec"), namespace)  # noqa: S102 - our own README
    verify = namespace["verify"]
    monkeypatch.setattr(namespace["time"], "time", lambda: float(b2["timestamp"]))
    body = b2["body"].encode()
    event_id = b2["event"]["event_id"]
    args = (b2["secret"], body, str(b2["timestamp"]), b2["signature"], event_id)
    assert verify(*args) is True
    assert verify(b2["secret"], body + b"\n", *args[2:]) is False
    assert verify(b2["secret"], body, str(b2["timestamp"] + 1), *args[3:]) is False
    assert verify(b2["secret"], body, str(b2["timestamp"]), b2["signature"], "other") is False
    # A non-ASCII header is a rejection, not a crash of the receiver.
    assert verify(*args[:3], "v1=é" + "0" * 63, *args[4:]) is False
    monkeypatch.setattr(namespace["time"], "time", lambda: float(b2["timestamp"] + 301))
    assert verify(*args) is False


# --- QA-06 in the case report --------------------------------------------------------------


def _record(directory: Path, outcome: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(SCRIPT), "--record-result", str(directory), outcome],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env={"PATH": os.environ["PATH"], **env},
    )


@pytest.mark.parametrize(("outcome", "status"), [("passed", "pass"), ("failed", "fail")])
def test_verdict_becomes_a_qa06_result_of_the_run(
    tmp_path: Path, outcome: str, status: str
) -> None:
    run = {"run_id": "20261213T150000Z-1a2b", "commit": None}
    (tmp_path / "qa-run.json").write_text(json.dumps(run, indent=2), encoding="utf-8")
    result = _record(tmp_path, outcome)
    assert result.returncode == 0, result.stderr
    run_id, results = cases_report.load_results(tmp_path / "cases", "20261213T150000Z-1a2b")
    assert run_id == "20261213T150000Z-1a2b"
    matrix = cases_report.parse_matrix(json.loads(MATRIX.read_text(encoding="utf-8")))
    report = cases_report.build_report(matrix, results)
    row = next(row for row in report["cases"] if row["id"] == "QA-06")
    assert row["status"] == status
    assert row["tests"] == [
        {"nodeid": "tools/clean_clone_check.sh::readme_on_a_clean_clone", "outcome": outcome}
    ]


@pytest.mark.parametrize("env", [{}, {"QA_RUN_ID": "ci-42"}])
def test_the_manifest_names_the_run(tmp_path: Path, env: dict[str, str]) -> None:
    (tmp_path / "qa-run.json").write_text('{"run_id": "ci-42"}', encoding="utf-8")
    assert _record(tmp_path, "passed", **env).returncode == 0
    run_id, _ = cases_report.load_results(tmp_path / "cases", "ci-42")
    assert run_id == "ci-42"


def test_a_qa_run_id_other_than_the_manifest_is_refused(tmp_path: Path) -> None:
    (tmp_path / "qa-run.json").write_text('{"run_id": "other"}', encoding="utf-8")
    result = _record(tmp_path, "passed", QA_RUN_ID="ci-42")
    assert result.returncode == 2
    assert "differs" in result.stderr
    assert not (tmp_path / "cases").exists()


def test_without_a_manifest_qa_run_id_names_the_run(tmp_path: Path) -> None:
    assert _record(tmp_path, "passed", QA_RUN_ID="ci-42").returncode == 0
    run_id, _ = cases_report.load_results(tmp_path / "cases", "ci-42")
    assert run_id == "ci-42"


def test_without_a_run_the_result_is_local(tmp_path: Path) -> None:
    assert _record(tmp_path, "passed").returncode == 0
    run_id, results = cases_report.load_results(tmp_path / "cases")
    assert run_id == cases_report.DEFAULT_RUN_ID
    assert [result.cases for result in results.values()] == [frozenset({"QA-06"})]


@pytest.mark.parametrize(
    ("outcome", "env"),
    [("skipped", {}), ("passed", {"QA_RUN_ID": "bad id/../x"})],
)
def test_record_refuses_bad_input(tmp_path: Path, outcome: str, env: dict[str, str]) -> None:
    assert _record(tmp_path, outcome, **env).returncode == 2
    assert not (tmp_path / "cases").exists()


def test_record_refuses_a_missing_directory(tmp_path: Path) -> None:
    assert _record(tmp_path / "nope", "passed").returncode == 2


# --- QA-06 "без секретов": no secret value in the reports or the log ----------------------

FAKE_SECRET = "5e" * 32  # a made-up value in the format of a generated secret


def _plant(root: Path) -> Path:
    """A clone after a run: secrets, reports and a log, none containing a secret yet."""
    (root / ".secrets").mkdir()
    (root / ".secrets" / "webhook_key").write_text(FAKE_SECRET + "\n", encoding="ascii")
    (root / ".secrets-test").mkdir()
    (root / ".secrets-test" / "api_key").write_text("ab" * 32, encoding="ascii")
    (root / "artifacts" / "logs").mkdir(parents=True)
    (root / "artifacts" / "logs" / "unit.pytest.log").write_text("3462 passed\n", "utf-8")
    log = root / "run.log"
    log.write_text("clean-clone: PASSED\n", encoding="utf-8")
    return log


def _scan(
    root: Path, log: Path, *options: str, fakes: Mapping[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(SCRIPT), "--scan-secrets", *options, str(root), str(log)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env={"PATH": os.environ["PATH"], **(fakes or {})},
        stdin=subprocess.DEVNULL,
    )


def test_scan_passes_without_a_secret_value(tmp_path: Path) -> None:
    result = _scan(tmp_path, _plant(tmp_path))
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""


@pytest.mark.parametrize("where", ["artifacts/logs/unit.pytest.log", "run.log"])
def test_scan_finds_a_planted_secret_without_printing_it(tmp_path: Path, where: str) -> None:
    log = _plant(tmp_path)
    with (tmp_path / where).open("a", encoding="utf-8") as file:
        file.write(f"Authorization: X-API-Key {FAKE_SECRET}\n")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert f"secret value found in {tmp_path / where}" in result.stderr
    assert FAKE_SECRET not in result.stdout + result.stderr


def test_scan_checks_every_secret_directory(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    log.write_text("token " + "ab" * 32 + "\n", encoding="utf-8")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert "ab" * 32 not in result.stderr


def test_scan_reports_an_unreadable_target(tmp_path: Path) -> None:
    _plant(tmp_path)
    directory = tmp_path / "artifacts" / "logs"
    directory.chmod(0)
    try:
        result = _scan(tmp_path, tmp_path / "run.log")
    finally:
        directory.chmod(0o755)
    assert result.returncode == 1  # tests run as an ordinary uid (the host user or 10001)
    assert f"secret scan could not read {tmp_path / 'artifacts'}" in result.stderr


def test_scan_without_secrets_checks_nothing_and_fails(tmp_path: Path) -> None:
    (tmp_path / "artifacts").mkdir()
    result = _scan(tmp_path, tmp_path / "run.log")
    assert result.returncode == 1
    assert f"secret scan read no secret value in {tmp_path}/.secrets*/" in result.stderr


def test_scan_of_secrets_the_user_cannot_read_fails(tmp_path: Path) -> None:
    """After bootstrap .secrets*/ are 0700 of uid 10001: the host user reads no value."""
    log = _plant(tmp_path)
    directories = [tmp_path / ".secrets", tmp_path / ".secrets-test"]
    for directory in directories:
        directory.chmod(0)
    try:
        result = _scan(tmp_path, log)
    finally:
        for directory in directories:
            directory.chmod(0o700)
    assert result.returncode == 1  # tests run as an ordinary uid (the host user or 10001)
    for directory in directories:
        assert f"secret scan could not read {directory}\n" in result.stderr
    assert "nothing was checked" in result.stderr


def test_scan_reports_an_unreadable_secret_file(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    secret = tmp_path / ".secrets" / "webhook_key"
    secret.chmod(0)
    try:
        result = _scan(tmp_path, log)
    finally:
        secret.chmod(0o600)
    assert result.returncode == 1
    assert result.stderr == f"secret scan could not read {secret}\n"


def test_scan_reports_unusable_secrets_without_matching_everything(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    for directory in (".secrets", ".secrets-test"):
        for file in (tmp_path / directory).iterdir():
            file.unlink()
    secrets = tmp_path / ".secrets"
    (secrets / "empty").write_text("", encoding="ascii")
    (secrets / "blank").write_text(" \r\n\n", encoding="ascii")
    (tmp_path / ".secrets-test" / "late").write_text("\n" + FAKE_SECRET, encoding="ascii")
    log.write_text(f"{FAKE_SECRET}\n", encoding="utf-8")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert result.stderr.splitlines() == [
        f"secret file is empty: {secrets / 'blank'}",
        f"secret file is empty: {secrets / 'empty'}",
        f"unexpected multi-line secret: {tmp_path / '.secrets-test' / 'late'}",
        f"secret scan read no secret value in {tmp_path}/.secrets*/: nothing was checked",
    ]


def test_scan_takes_the_whole_file_like_the_readers(tmp_path: Path) -> None:
    """settings.read_secret: the file's content with trailing whitespace stripped."""
    log = _plant(tmp_path)
    (tmp_path / ".secrets" / "webhook_key").write_text(FAKE_SECRET + " \t\r\n\n \n", "ascii")
    log.write_text(f"key={FAKE_SECRET}\n", encoding="utf-8")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert result.stderr == f"secret value found in {log}\n"


def test_scan_refuses_a_multi_line_secret(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    secret = tmp_path / ".secrets" / "webhook_key"
    secret.write_text(f"{FAKE_SECRET}\n{'cd' * 32}\n", encoding="ascii")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert result.stderr == f"unexpected multi-line secret: {secret}\n"


def test_scan_reads_hidden_and_nested_secret_files(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    nested = tmp_path / ".secrets-test" / "old"
    nested.mkdir()
    (nested / ".api_key.0f1e.partial").write_text("cd" * 32 + "\n", encoding="ascii")
    log.write_text("cd" * 32 + "\n", encoding="utf-8")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert result.stderr == f"secret value found in {log}\n"


def test_scan_follows_no_symlink(tmp_path: Path) -> None:
    log = _plant(tmp_path)
    link = tmp_path / ".secrets" / "link"
    link.symlink_to(tmp_path / ".secrets-test" / "api_key")
    # A link in artifacts/ to a secret is not followed either (it would always be a hit).
    (tmp_path / "artifacts" / "secret").symlink_to(tmp_path / ".secrets" / "webhook_key")
    result = _scan(tmp_path, log)
    assert result.returncode == 1
    assert result.stderr == f"not a regular secret file: {link}\n"


@pytest.mark.parametrize("missing", ["artifacts", "run.log"])
@pytest.mark.parametrize("container", [False, True])
def test_scan_fails_on_a_missing_target(tmp_path: Path, missing: str, container: bool) -> None:
    root = tmp_path / "clone"
    root.mkdir()
    log = _plant(root)
    if missing == "artifacts":
        shutil.rmtree(root / missing)
    else:
        log.unlink()
    result = _scan_in_container(root, log) if container else _scan(root, log)
    assert result.returncode == 1
    assert result.stderr == f"secret scan target is missing: {root / missing}\n"


def _fake(directory: Path, name: str, interpreter: str, text: str) -> dict[str, str]:
    """The environment in which the script's ``name`` runs ``text`` instead.

    Not an executable on ``PATH``: /tmp of the qa container is noexec. The script is bash, so
    an exported function of that name takes precedence over any program; it hands its
    arguments and stdin to ``interpreter`` with the fake's file.
    """
    directory.mkdir(exist_ok=True)
    program = directory / name
    program.write_text(text, encoding="utf-8")
    return {f"BASH_FUNC_{name}%%": f"() {{ '{interpreter}' '{program}' \"$@\"; }}"}


def test_scan_gives_grep_the_values_on_stdin_never_in_argv(tmp_path: Path) -> None:
    root, record = tmp_path / "clone", tmp_path / "record"
    root.mkdir()
    record.mkdir()
    log = _plant(root)
    log.write_text(f"token {FAKE_SECRET}\n", encoding="utf-8")
    grep = shutil.which("grep")
    assert grep is not None
    bash = shutil.which("bash")
    assert bash is not None
    fakes = _fake(
        tmp_path / "bin",
        "grep",
        bash,
        f"printf '%s\\n' \"$@\" >>'{record}/argv'\n"
        f"cat >'{record}/stdin.'$$\nexec '{grep}' \"$@\" <'{record}/stdin.'$$\n",
    )
    # The scan itself runs in `sh -c`, which takes no exported function unless it is bash:
    # here `sh` is a link to bash (in POSIX mode by that name), on an executable mount.
    (tmp_path / "bin" / "sh").symlink_to(bash)
    fakes["PATH"] = f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}"
    result = _scan(root, log, fakes=fakes)
    assert result.returncode == 1
    assert result.stderr == f"secret value found in {log}\n"
    argv = (record / "argv").read_text(encoding="ascii")
    assert FAKE_SECRET not in argv
    assert "ab" * 32 not in argv
    assert "-f\n-\n" in argv
    # Each call reads one pattern from stdin: the value alone, no empty line that would match
    # everything (a secret file ends with a newline or not), once per target.
    patterns = [file.read_text("ascii") for file in record.glob("stdin.*")]
    assert sorted(pattern.removesuffix("\n") for pattern in patterns) == sorted(
        [FAKE_SECRET, "ab" * 32] * 2
    )
    assert all("\n" not in pattern.removesuffix("\n") for pattern in patterns)


FAKE_DOCKER = """
import json
import os
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
here = Path(sys.argv[0]).parent
(here / "docker.json").write_text(json.dumps({"argv": args, "env": dict(os.environ)}))
# The container: /clone is the mounted directory, /tmp/cc-log a copy of stdin.
source = args[args.index("-v") + 1].removesuffix(":/clone:ro")
copy = str(here / "cc-log")
script = args[args.index("-c") + 1].replace("/tmp/cc-log", copy)
names = {"/clone": source, "/tmp/cc-log": copy}
rest = [names.get(arg, arg) for arg in args[args.index("-c") + 2 :]]
run = subprocess.run(["sh", "-c", script, *rest], check=False, capture_output=True, text=True)
# Output with the paths as seen inside the container.
sys.stdout.write(run.stdout.replace(copy, "/tmp/cc-log").replace(source, "/clone"))
sys.exit(run.returncode)
"""


def _scan_in_container(root: Path, log: Path) -> subprocess.CompletedProcess[str]:
    fakes = _fake(root.parent / "bin", "docker", sys.executable, FAKE_DOCKER)
    return _scan(root, log, "--container", fakes=fakes)


def _docker_call(root: Path) -> Any:
    return json.loads((root.parent / "bin" / "docker.json").read_text("utf-8"))


def test_container_scan_runs_as_the_owner_of_the_secrets(tmp_path: Path) -> None:
    root = tmp_path / "clone"
    root.mkdir()
    log = _plant(root)
    result = _scan_in_container(root, log)
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    argv = _docker_call(root)["argv"]
    assert argv[:1] == ["run"]
    for option in (["--user", "10001:10001"], ["--network", "none"], ["--cap-drop", "ALL"]):
        assert option in [argv[index : index + 2] for index in range(len(argv))]
    assert ["-v", f"{root}:/clone:ro"] in [argv[index : index + 2] for index in range(len(argv))]
    assert argv[-3:-1] == ["sh", "/clone"]  # then the copy of the log inside the container


@pytest.mark.parametrize("where", ["artifacts/logs/unit.pytest.log", "run.log"])
def test_container_scan_keeps_values_out_of_docker_argv_and_env(tmp_path: Path, where: str) -> None:
    root = tmp_path / "clone"
    root.mkdir()
    log = _plant(root)
    with (root / where).open("a", encoding="utf-8") as file:
        file.write(f"Authorization: X-API-Key {FAKE_SECRET}\n")
    result = _scan_in_container(root, log)
    assert result.returncode == 1
    assert result.stderr == f"secret value found in {root / where}\n"
    docker = _docker_call(root)
    for value in (FAKE_SECRET, "ab" * 32):
        assert not any(value in arg for arg in docker["argv"])
        assert not any(value in item for pair in docker["env"].items() for item in pair)


def test_container_scan_without_secrets_fails(tmp_path: Path) -> None:
    root = tmp_path / "clone"
    (root / "artifacts").mkdir(parents=True)
    (root / "run.log").write_text("clean-clone: PASSED\n", encoding="utf-8")
    result = _scan_in_container(root, root / "run.log")
    assert result.returncode == 1
    assert result.stderr == (
        f"secret scan read no secret value in {root}/.secrets*/: nothing was checked\n"
    )


def test_container_scan_names_an_unreadable_log_and_scans_the_rest(tmp_path: Path) -> None:
    root = tmp_path / "clone"
    root.mkdir()
    log = _plant(root)
    (root / "artifacts" / "leak.txt").write_text(FAKE_SECRET, encoding="ascii")
    log.chmod(0)
    try:
        result = _scan_in_container(root, log)
    finally:
        log.chmod(0o644)
    assert result.returncode == 1  # tests run as an ordinary uid (the host user or 10001)
    assert sorted(result.stderr.splitlines()) == [
        f"secret scan could not read {log}",
        f"secret value found in {root / 'artifacts' / 'leak.txt'}",
    ]


def test_container_scan_refuses_a_root_docker_cannot_mount(tmp_path: Path) -> None:
    root = tmp_path / "a:b"
    root.mkdir()
    log = _plant(root)
    result = _scan_in_container(root, log)
    assert result.returncode == 1
    assert result.stderr == (
        f'secret scan did not run: {root} contains ":", which docker run -v cannot mount\n'
    )
    assert not (tmp_path / "bin" / "docker.json").exists()
