"""``tools/bootstrap-entrypoint.sh``: the run directory of bootstrap-test (spec §8.3).

The script runs as root in the container, with CAP_CHOWN, CAP_SETUID and CAP_SETGID only.
Here it runs unprivileged on real directories, with what needs root replaced: ``id`` says 0,
``stat`` reports the owner a test assigns, ``chown`` and the ``setpriv ... chmod`` that follows
it are recorded. They are exported bash functions, not programs on ``PATH``, because /tmp of the
qa container is noexec; the final ``exec setpriv ... python`` bypasses functions, so ``PATH``
holds ``setpriv`` as a link to ``true`` (a link runs from where its target lies).
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "bootstrap-entrypoint.sh"
APP = "10001:10001"


def _run(
    tmp_path: Path, artifacts: Path, owners: dict[Path, str]
) -> subprocess.CompletedProcess[str]:
    """The entrypoint as root with ``ARTIFACTS_DIR=artifacts``; ``owners`` is what stat says."""
    secrets = tmp_path / "secrets"
    secrets.mkdir(exist_ok=True)
    table = tmp_path / "owners"
    lines = [f"{path}\t{owner}" for path, owner in {secrets: APP, **owners}.items()]
    table.write_text("\n".join(lines) + "\n", encoding="utf-8")
    log = tmp_path / "calls"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    true = shutil.which("true")
    assert true is not None
    (bin_dir / "setpriv").symlink_to(true)
    functions = {
        "id": "() { echo 0; }",
        # stat -c %u:%g -- PATH: the owner from the table.
        "stat": f'() {{ awk -F "\\t" -v p="${{@: -1}}" \'$1 == p {{ print $2 }}\' "{table}"; }}',
        "chown": f'() {{ echo "chown $*" >> "{log}"; }}',
        "setpriv": f'() {{ echo "setpriv $*" >> "{log}"; }}',
    }
    return subprocess.run(
        ["bash", str(SCRIPT)],
        env={
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "SECRETS_DIR": str(secrets),
            "ARTIFACTS_DIR": str(artifacts),
            **{f"BASH_FUNC_{name}%%": body for name, body in functions.items()},
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def _calls(tmp_path: Path) -> list[str]:
    log = tmp_path / "calls"
    return log.read_text(encoding="utf-8").splitlines() if log.exists() else []


@pytest.mark.parametrize("owner", ["0:0", "1000:1000"])
def test_an_empty_foreign_directory_is_taken_over(tmp_path: Path, owner: str) -> None:
    """Created by Docker (root) or by ``mkdir`` on the host: handed to the app user, 0755."""
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    result = _run(tmp_path, artifacts, {artifacts: owner})
    assert result.returncode == 0, result.stderr
    assert _calls(tmp_path) == [
        f"chown {APP} -- {artifacts}",
        "setpriv --reuid=10001 --regid=10001 --clear-groups --inh-caps=-all"
        f" -- chmod 0755 -- {artifacts}",
    ]


def test_a_directory_of_the_app_user_is_kept_with_its_contents(tmp_path: Path) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "qa-run.json").write_text("{}", encoding="utf-8")
    result = _run(tmp_path, artifacts, {artifacts: APP})
    assert result.returncode == 0, result.stderr
    assert _calls(tmp_path) == []
    assert (artifacts / "qa-run.json").exists()


@pytest.mark.parametrize("entry", ["report.json", ".hidden"])
def test_a_non_empty_foreign_directory_is_refused(tmp_path: Path, entry: str) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / entry).write_text("x", encoding="utf-8")
    result = _run(tmp_path, artifacts, {artifacts: "1000:1000"})
    assert result.returncode == 1
    assert result.stderr.startswith(
        f"bootstrap: error: {artifacts} belongs to uid:gid 1000:1000 and is not empty"
    )
    assert _calls(tmp_path) == []


@pytest.mark.parametrize("kind", ["missing", "file", "symlink"])
def test_anything_but_a_directory_is_refused(tmp_path: Path, kind: str) -> None:
    """Inside the container only: a host-side symlink arrives resolved (see the script)."""
    artifacts = tmp_path / "artifacts"
    if kind == "file":
        artifacts.write_text("x", encoding="utf-8")
    elif kind == "symlink":
        (tmp_path / "elsewhere").mkdir()
        artifacts.symlink_to(tmp_path / "elsewhere")
    result = _run(tmp_path, artifacts, {artifacts: "0:0"})
    assert result.returncode == 1
    assert result.stderr == f"bootstrap: error: {artifacts} is not a directory\n"
    assert _calls(tmp_path) == []
