"""How coverage reaches child processes with the project's own configuration (spike 0.6).

A driver runs under ``coverage run`` with ``pyproject.toml`` from the repository, exactly as
``qa unit`` and ``qa test`` do, and starts children the way the suites will: with another
working directory, in isolated mode (``-I``), stopped by SIGTERM with and without a handler,
killed by SIGKILL, and with an environment that does not inherit the coverage variables.

Findings, enforced here so that a configuration change cannot silently undo them:

* ``patch = ["subprocess"]`` exports ``COVERAGE_PROCESS_CONFIG``; coverage's own ``.pth`` file
  starts measurement in every Python child that inherits it, whatever its cwd, also under -I;
* a child started with a fresh environment is not measured;
* data is written at interpreter exit: a graceful SIGTERM handler (uvicorn, the worker) keeps
  it, an unhandled SIGTERM and SIGKILL lose the whole process, so every branch reached only
  by a killed process must also run in a controlled test (test plan §9.1);
* ``os._exit`` skips the interpreter exit; ``patch = ["_exit"]`` saves the data first, so the
  worker, which always ends through ``os._exit``, is measured too;
* the data file is absolute and every process adds ``<host>.pid<pid>.<random>``, so files of
  several containers can share one mounted directory;
* ``relative_files`` stores paths relative to the working directory of the measured process,
  and ``combine`` relativizes the absolute paths of children that ran elsewhere against its
  own working directory. So ``combine`` runs in the same root as the suites (the qa
  container's WORKDIR); in another checkout only the relative paths would merge.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest
from coverage import CoverageData

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
PROBE_MODULE = "src/payments/tools/cases_report.py"
_SUFFIX = re.compile(r"\.coverage\.(?P<host>.+)\.pid(?P<pid>\d+)\.X\w+\.H\w+")

DRIVER = r"""
import json, os, signal, subprocess, sys

PROBE = "from payments.tools.cases_report import tier_rank; tier_rank('P1')"
WAIT = PROBE + "; import signal, sys, time; {} print('ready', flush=True); time.sleep(60)"
HANDLER = "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0));"
child_cwd = sys.argv[1]
pids = {}

for name, code, sig in (
    ("sigterm-handled", WAIT.format(HANDLER), signal.SIGTERM),
    ("sigterm-unhandled", WAIT.format(""), signal.SIGTERM),
    ("sigkill", WAIT.format(HANDLER), signal.SIGKILL),
    ("other-cwd", PROBE, None),
    ("root-cwd", PROBE, None),
    ("fresh-env", PROBE, None),
    ("os-exit", PROBE + "; import os; os._exit(3)", None),
):
    env = os.environ if name != "fresh-env" else {"PATH": os.environ["PATH"]}
    cwd = None if name == "root-cwd" else child_cwd
    child = subprocess.Popen(
        [sys.executable, "-I", "-c", code], cwd=cwd, env=env, stdout=subprocess.PIPE
    )
    if sig is not None:
        assert child.stdout.readline() == b"ready\n", name
        child.send_signal(sig)
    child.wait(timeout=30)
    child.stdout.close()
    pids[name] = {"pid": child.pid, "returncode": child.returncode}

print(json.dumps(pids))
"""


@dataclass(frozen=True, slots=True)
class Spike:
    data_dir: Path
    children: dict[str, dict[str, int]]

    def files_of(self, name: str) -> list[Path]:
        pid = str(self.children[name]["pid"])
        return [
            path
            for path in self.data_dir.glob(".coverage.*")
            if (match := _SUFFIX.fullmatch(path.name)) and match["pid"] == pid
        ]

    def measured(self, name: str) -> set[str]:
        files = self.files_of(name)
        assert len(files) <= 1
        if not files:
            return set()
        data = CoverageData(str(files[0]))
        data.read()
        return {path for path in data.measured_files() if data.lines(path)}


def _clean_env(**extra: str) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("COVERAGE_")}
    return {**env, **extra}


@pytest.fixture(scope="module")
def spike(tmp_path_factory: pytest.TempPathFactory) -> Spike:
    base = tmp_path_factory.mktemp("coverage-processes")
    (base / "elsewhere").mkdir()
    (base / "driver.py").write_text(DRIVER, encoding="utf-8")
    data_dir = base / "data"
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "coverage",
            "run",
            "--rcfile",
            str(ROOT / "pyproject.toml"),
            str(base / "driver.py"),
            str(base / "elsewhere"),
        ],
        cwd=ROOT,
        env=_clean_env(COVERAGE_FILE=str(data_dir / ".coverage")),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    children = json.loads(done.stdout.strip().splitlines()[-1])
    return Spike(data_dir, children)


def test_child_in_another_directory_and_isolated_mode_is_measured(spike: Spike) -> None:
    assert spike.children["other-cwd"]["returncode"] == 0
    assert any(path.endswith(PROBE_MODULE) for path in spike.measured("other-cwd"))
    # The data file is absolute: nothing lands in the child's working directory.
    assert not list((spike.data_dir.parent / "elsewhere").iterdir())


def test_child_with_a_fresh_environment_is_not_measured(spike: Spike) -> None:
    assert spike.children["fresh-env"]["returncode"] == 0
    assert spike.files_of("fresh-env") == []


def test_os_exit_keeps_data(spike: Spike) -> None:
    assert spike.children["os-exit"]["returncode"] == 3
    assert any(path.endswith(PROBE_MODULE) for path in spike.measured("os-exit"))


def test_graceful_sigterm_keeps_data(spike: Spike) -> None:
    assert spike.children["sigterm-handled"]["returncode"] == 0
    assert any(path.endswith(PROBE_MODULE) for path in spike.measured("sigterm-handled"))


@pytest.mark.parametrize(("name", "signal_number"), [("sigterm-unhandled", 15), ("sigkill", 9)])
def test_killed_process_loses_its_data(spike: Spike, name: str, signal_number: int) -> None:
    assert spike.children[name]["returncode"] == -signal_number
    assert spike.files_of(name) == []


def test_data_files_are_named_per_host_and_process(spike: Spike) -> None:
    names = [path.name for path in spike.data_dir.glob(".coverage.*")]
    matches = [_SUFFIX.fullmatch(name) for name in names]
    assert all(matches)
    assert {match["host"] for match in matches if match} == {socket.gethostname()}
    assert len({match["pid"] for match in matches if match}) == len(names) == 5  # driver + 4


def _combine(root: Path, spike: Spike, target: Path) -> tuple[str, set[str]]:
    """Copy the spike's data files to ``target`` and combine them from ``root``."""
    target.mkdir(parents=True)
    for path in spike.data_dir.glob(".coverage.*"):
        shutil.copy(path, target / path.name)
    # A truncated file, as a process killed while saving would leave, is skipped with a warning.
    (target / ".coverage.host.pid1.Xbroken.Hbroken").write_bytes(b"SQLite")
    done = subprocess.run(
        [sys.executable, "-m", "coverage", "combine", "--keep", str(target)],
        cwd=root,
        env=_clean_env(COVERAGE_FILE=str(target / ".coverage")),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    data = CoverageData(str(target / ".coverage"))
    data.read()
    return done.stderr, {path for path in data.measured_files() if data.lines(path)}


def test_combine_in_the_same_root_makes_every_path_relative(spike: Spike, tmp_path: Path) -> None:
    """``qa coverage-gate`` runs in the same WORKDIR as ``qa unit`` and ``qa test``."""
    assert spike.measured("other-cwd") == {str(ROOT / PROBE_MODULE)}
    assert spike.measured("root-cwd") == {PROBE_MODULE}
    stderr, measured = _combine(ROOT, spike, tmp_path / "artifacts")
    assert "1 file errored" in stderr
    assert measured == {PROBE_MODULE}


def test_combine_in_another_root_keeps_foreign_absolute_paths(spike: Spike, tmp_path: Path) -> None:
    """Relative paths travel between checkouts; a child's absolute path does not."""
    other_root = tmp_path / "checkout"
    other_root.mkdir()
    shutil.copy(ROOT / "pyproject.toml", other_root / "pyproject.toml")
    _, measured = _combine(other_root, spike, other_root / "artifacts")
    assert measured == {PROBE_MODULE, str(ROOT / PROBE_MODULE)}
