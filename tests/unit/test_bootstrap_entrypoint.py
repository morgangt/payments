"""``tools/bootstrap-entrypoint.sh``: the directories it hands to uid 10001 (spec §8.3).

The script runs as root in the container, with CAP_CHOWN, CAP_SETUID and CAP_SETGID only.
Here it runs unprivileged on real directories, with what needs root replaced: ``id`` says 0,
``stat`` reports the owner a test assigns, ``chown``, ``chmod`` and the ``setpriv ... chmod``
of a taken-over run directory are recorded, and ``cat /proc/self/mountinfo`` reads a file the
test writes. They are exported bash functions, not programs on ``PATH``, because /tmp of the qa
container is noexec; the final ``exec setpriv ... python`` bypasses functions, so ``PATH`` holds
``setpriv`` as a link to ``true`` (a link runs from where its target lies).
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "bootstrap-entrypoint.sh"
APP = "10001:10001"
HOST = "/home/dev/payments"  # where compose's bind mounts come from in the fake mountinfo


def mount_line(source: str, target: Path | str, mount_id: int = 900) -> str:
    """One /proc/self/mountinfo entry: a bind mount of host path ``source`` at ``target``."""
    return f"{mount_id} 800 8:1 {source} {target} rw,nosuid,relatime - ext4 /dev/sda1 rw"


def _mountinfo(secrets: Path, artifacts: Path) -> str:
    """What Docker Engine shows for compose.bootstrap.yaml's bootstrap-test."""
    return "\n".join(
        [
            "800 1 0:50 / / rw,relatime - overlay overlay rw",
            mount_line(f"{HOST}/.secrets-test", secrets, 901),
            mount_line(f"{HOST}/artifacts", artifacts, 902),
        ]
    )


def _run(
    tmp_path: Path,
    artifacts: Path,
    owners: dict[Path, str],
    unlistable: Path | None = None,
    *,
    modes: dict[Path, str] | None = None,
    mountinfo: str | None = None,
    host_name: str = ".secrets-test",
) -> subprocess.CompletedProcess[str]:
    """The entrypoint as root with ``ARTIFACTS_DIR=artifacts``; ``owners`` is what stat says,
    ``modes`` what ``stat -c %a`` says (755 by default). ``ls`` fails on ``unlistable``, as it
    does for root without CAP_DAC_READ_SEARCH on a directory whose owner bits deny it.
    ``mountinfo`` replaces the entries of the two bind mounts (``""`` makes it unreadable)."""
    secrets = tmp_path / "secrets"
    secrets.mkdir(exist_ok=True)
    table = tmp_path / "owners"
    modes = modes or {}
    lines = [
        f"{path}\t{owner}\t{modes.get(path, '755')}"
        for path, owner in {secrets: APP, **owners}.items()
    ]
    table.write_text("\n".join(lines) + "\n", encoding="utf-8")
    fake_mountinfo = tmp_path / "mountinfo"
    if mountinfo != "":
        text = _mountinfo(secrets, artifacts) if mountinfo is None else mountinfo
        fake_mountinfo.write_text(text + "\n", encoding="utf-8")
    log = tmp_path / "calls"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    true = shutil.which("true")
    assert true is not None
    (bin_dir / "setpriv").symlink_to(true)
    functions = {
        "id": "() { echo 0; }",
        # stat -c %u:%g -- PATH: the owner from the table; stat -c %a -- PATH: the mode.
        "stat": (
            f'() {{ local c=2; [[ "$2" == %a ]] && c=3; awk -F "\\t" -v p="${{@: -1}}" -v c="$c"'
            f" '$1 == p {{ print $c }}' \"{table}\"; }}"
        ),
        "cat": (
            '() { if [[ "$1" == /proc/self/mountinfo ]]; then'
            f' command cat "{fake_mountinfo}"; else command cat "$@"; fi; }}'
        ),
        "chown": f'() {{ echo "chown $*" >> "{log}"; }}',
        "setpriv": f'() {{ echo "setpriv $*" >> "{log}"; }}',
        "chmod": f'() {{ echo "chmod $*" >> "{log}"; }}',
    }
    if unlistable is not None:
        functions["ls"] = (
            f'() {{ if [[ "${{@: -1}}" == "{unlistable}" ]]; then echo denied >&2; return 2; fi;'
            ' command ls "$@"; }'
        )
    return subprocess.run(
        ["bash", str(SCRIPT)],
        env={
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "SECRETS_DIR": str(secrets),
            "SECRETS_HOST_NAME": host_name,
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


@pytest.mark.parametrize("entry", ["db_api_password", ".hidden"])
def test_a_secrets_directory_of_root_with_contents_is_refused(tmp_path: Path, entry: str) -> None:
    """Docker creates an empty one; a full one of root is something else (the mount reached
    a host directory through a symlink, a copy made with sudo) and is not taken over."""
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    (secrets / entry).write_text("x", encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: APP})
    assert result.returncode == 1
    assert result.stderr.startswith(
        f"bootstrap: error: {secrets} belongs to uid:gid 0:0 and is not empty"
    )
    assert _calls(tmp_path) == []


def test_an_empty_secrets_directory_of_root_is_taken_over(tmp_path: Path) -> None:
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: APP})
    assert result.returncode == 0, result.stderr
    assert _calls(tmp_path) == [f"chmod 0755 -- {secrets}", f"chown {APP} -- {secrets}"]


@pytest.mark.parametrize("which", ["secrets", "artifacts"])
def test_a_directory_that_cannot_be_listed_is_not_taken_for_empty(
    tmp_path: Path, which: str
) -> None:
    secrets, artifacts = tmp_path / "secrets", tmp_path / "artifacts"
    secrets.mkdir()
    artifacts.mkdir()
    if which == "secrets":
        target, owners = secrets, {secrets: "0:0", artifacts: APP}
    else:
        target, owners = artifacts, {secrets: APP, artifacts: "1000:1000"}
    result = _run(tmp_path, artifacts, owners, unlistable=target)
    assert result.returncode == 1
    assert result.stderr.endswith(f"bootstrap: error: cannot list {target}\n")
    assert _calls(tmp_path) == []


# --- the source of the bind mounts and the mode of a root directory -----------------------


def _dirs(tmp_path: Path) -> tuple[Path, Path]:
    secrets, artifacts = tmp_path / "secrets", tmp_path / "artifacts"
    secrets.mkdir()
    artifacts.mkdir()
    return secrets, artifacts


@pytest.mark.parametrize(
    ("which", "source"),
    [
        ("secrets", "/srv"),  # .secrets-test -> /srv on the host: Docker mounts the target
        ("secrets", "/var/empty"),
        ("secrets", f"{HOST}/.secrets"),  # the other profile's directory
        ("secrets", "/"),
        ("artifacts", "/mnt"),
        ("artifacts", f"{HOST}/artifacts-old"),
    ],
)
def test_a_mount_from_a_directory_of_another_name_is_refused(
    tmp_path: Path, which: str, source: str
) -> None:
    """A host symlink of that name shows up as its target's path; nothing is taken over."""
    secrets, artifacts = _dirs(tmp_path)
    sources = {"secrets": f"{HOST}/.secrets-test", "artifacts": f"{HOST}/artifacts"}
    sources[which] = source
    target = {"secrets": secrets, "artifacts": artifacts}[which]
    mountinfo = "\n".join(
        [
            mount_line(sources["secrets"], secrets, 901),
            mount_line(sources["artifacts"], artifacts, 902),
        ]
    )
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: "0:0"}, mountinfo=mountinfo)
    assert result.returncode == 1
    assert result.stderr.startswith(f"bootstrap: error: {target} is mounted from {source}, ")
    assert _calls(tmp_path) == []


@pytest.mark.parametrize(
    "prefix", ["/host_mnt/Users/dev/payments", "/@home/dev/payments", "/run/desktop/mnt/host/c"]
)
def test_any_prefix_of_the_host_path_is_accepted(tmp_path: Path, prefix: str) -> None:
    """Docker Desktop, VMs and btrfs subvolumes change the prefix, never the last name."""
    secrets, artifacts = _dirs(tmp_path)
    mountinfo = "\n".join(
        [
            mount_line(f"{prefix}/.secrets-test", secrets, 901),
            mount_line(f"{prefix}/artifacts", artifacts, 902),
        ]
    )
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: APP}, mountinfo=mountinfo)
    assert result.returncode == 0, result.stderr
    assert _calls(tmp_path) == [f"chmod 0755 -- {secrets}", f"chown {APP} -- {secrets}"]


def test_the_entry_on_top_of_a_mount_point_counts(tmp_path: Path) -> None:
    secrets, artifacts = _dirs(tmp_path)
    mountinfo = "\n".join(
        [
            mount_line(f"{HOST}/.secrets-test", secrets, 901),
            mount_line(f"{HOST}/artifacts", artifacts, 902),
            mount_line("/srv", secrets, 903),  # mounted later, over the first one
        ]
    )
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: APP}, mountinfo=mountinfo)
    assert result.returncode == 1
    assert f"{secrets} is mounted from /srv" in result.stderr


@pytest.mark.parametrize("which", ["secrets", "artifacts"])
def test_a_directory_that_is_no_mount_point_is_refused(tmp_path: Path, which: str) -> None:
    secrets, artifacts = _dirs(tmp_path)
    kept = {
        "secrets": (f"{HOST}/artifacts", artifacts),
        "artifacts": (f"{HOST}/.secrets-test", secrets),
    }
    source, target = kept[which]
    result = _run(tmp_path, artifacts, {}, mountinfo=mount_line(source, target))
    missing = {"secrets": secrets, "artifacts": artifacts}[which]
    assert result.returncode == 1
    assert result.stderr == (
        f"bootstrap: error: {missing} is not a mount point in /proc/self/mountinfo;"
        " refusing to touch it\n"
    )
    assert _calls(tmp_path) == []


@pytest.mark.parametrize("text", ["", "garbage", "1 2 3 4"])
def test_mountinfo_that_cannot_be_read_or_parsed_is_a_refusal(tmp_path: Path, text: str) -> None:
    secrets, artifacts = _dirs(tmp_path)
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: "0:0"}, mountinfo=text)
    assert result.returncode == 1
    assert "refusing to touch it" in result.stderr or "cannot read" in result.stderr
    assert _calls(tmp_path) == []


@pytest.mark.parametrize("name", ["", "secrets", ".secrets/", "../.secrets"])
def test_the_expected_host_name_must_be_one_of_the_two(tmp_path: Path, name: str) -> None:
    _, artifacts = _dirs(tmp_path)
    result = _run(tmp_path, artifacts, {}, host_name=name)
    assert result.returncode == 1
    assert (
        result.stderr == "bootstrap: error: SECRETS_HOST_NAME must be .secrets or .secrets-test\n"
    )


@pytest.mark.parametrize("mode", ["1777", "777", "775", "757", "2755", "4755", "1755"])
@pytest.mark.parametrize("which", ["secrets", "artifacts"])
def test_a_root_directory_with_more_than_0755_is_not_taken_over(
    tmp_path: Path, which: str, mode: str
) -> None:
    """Sticky and world-writable (like a scratch dir), setgid and group-writable (/var/local)."""
    secrets, artifacts = _dirs(tmp_path)
    target = {"secrets": secrets, "artifacts": artifacts}[which]
    owners = {secrets: APP, artifacts: APP, target: "0:0"}
    result = _run(tmp_path, artifacts, owners, modes={target: mode})
    assert result.returncode == 1
    assert result.stderr.startswith(f"bootstrap: error: {target} belongs to root with mode {mode} ")
    assert _calls(tmp_path) == []


@pytest.mark.parametrize("mode", ["755", "750", "700", "555"])
def test_a_root_directory_within_0755_is_taken_over(tmp_path: Path, mode: str) -> None:
    secrets, artifacts = _dirs(tmp_path)
    result = _run(tmp_path, artifacts, {secrets: "0:0", artifacts: APP}, modes={secrets: mode})
    assert result.returncode == 0, result.stderr
    assert _calls(tmp_path) == [f"chmod 0755 -- {secrets}", f"chown {APP} -- {secrets}"]


def test_compose_names_the_host_directory_of_each_profile() -> None:
    services = yaml.safe_load(
        (SCRIPT.parents[1] / "compose.bootstrap.yaml").read_text(encoding="utf-8")
    )["services"]
    for service, name in (("bootstrap", ".secrets"), ("bootstrap-test", ".secrets-test")):
        spec = services[service]
        assert spec["environment"]["SECRETS_HOST_NAME"] == name
        sources = {v["target"]: v["source"] for v in spec["volumes"]}
        assert sources["/secrets"] == f"./{name}"
        if "ARTIFACTS_DIR" in spec["environment"]:
            assert sources[spec["environment"]["ARTIFACTS_DIR"]] == "./artifacts"
