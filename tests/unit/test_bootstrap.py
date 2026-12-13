from __future__ import annotations

import errno
import os
import re
import secrets
import stat
import subprocess
import sys
from pathlib import Path

import pytest
from tools import bootstrap
from tools.bootstrap import LOCAL_SECRETS, TEST_SECRETS, main, parse_secret

pytestmark = pytest.mark.unit

HEX64 = re.compile(r"[0-9a-f]{64}")
VALID = "0123456789abcdef" * 4


def _hex(byte: int) -> str:
    return f"{byte:02x}" * 32


def _mkdir(directory: Path, mode: int = 0o700) -> None:
    directory.mkdir(parents=True)
    directory.chmod(mode)


def _put(path: Path, content: bytes | str, mode: int = 0o600) -> None:
    path.write_bytes(content.encode() if isinstance(content, str) else content)
    path.chmod(mode)


def _contents(directory: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in sorted(directory.iterdir())}


def _run(directory: Path, capsys: pytest.CaptureFixture[str], *extra: str) -> tuple[int, str]:
    code = main(["--dir", str(directory), *extra])
    captured = capsys.readouterr()
    return code, captured.out + captured.err


def _assert_no_values(output: str, directory: Path) -> None:
    for value in _contents(directory).values():
        text = value.decode("ascii", "replace").strip()
        if text:
            assert text.lower() not in output.lower()


@pytest.fixture
def secrets_dir(tmp_path: Path) -> Path:
    return tmp_path / "secrets"


# --- generation --------------------------------------------------------------------------


@pytest.mark.case("OPS-01")
@pytest.mark.parametrize(("profile", "names"), [("local", LOCAL_SECRETS), ("test", TEST_SECRETS)])
def test_creates_exactly_the_profile_files(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], profile: str, names: tuple[str, ...]
) -> None:
    code, output = _run(secrets_dir, capsys, "--profile", profile)
    assert code == 0
    assert sorted(path.name for path in secrets_dir.iterdir()) == sorted(names)
    for name in names:
        assert f"created  {name}" in output
    assert f"{len(names)} created, 0 kept" in output


def test_profiles_match_spec() -> None:
    assert LOCAL_SECRETS == (
        "api_key",
        "webhook_key",
        "db_admin_password",
        "db_migrator_password",
        "db_api_password",
        "db_worker_password",
        "amqp_password",
        "db_diag_password",
    )
    # the diagnostics role exists in the local stack only, the test accounts in the test one
    assert set(LOCAL_SECRETS) - set(TEST_SECRETS) == {"db_diag_password"}
    assert set(TEST_SECRETS) - set(LOCAL_SECRETS) == {"db_test_password", "amqp_test_password"}
    assert len(set(TEST_SECRETS)) == len(TEST_SECRETS)


@pytest.mark.case("SEC-09")
def test_values_are_64_lowercase_hex_without_newline(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(secrets_dir, capsys, "--profile", "test")[0] == 0
    for name, raw in _contents(secrets_dir).items():
        assert len(raw) == 64, name
        assert not raw.endswith((b"\n", b"\r", b" "))
        assert HEX64.fullmatch(raw.decode("ascii")), name
        assert len(bytes.fromhex(raw.decode("ascii"))) == 32


@pytest.mark.case("SEC-09")
def test_all_values_distinct(secrets_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(secrets_dir, capsys, "--profile", "test")[0] == 0
    values = list(_contents(secrets_dir).values())
    assert len(set(values)) == len(values) == len(TEST_SECRETS)


def test_generate_secret_uses_32_random_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    requested: list[int] = []

    def fake_token_bytes(size: int) -> bytes:
        requested.append(size)
        return bytes(range(size))

    monkeypatch.setattr(secrets, "token_bytes", fake_token_bytes)
    assert bootstrap.generate_secret() == bytes(range(32)).hex()
    assert requested == [32]


def test_generate_secret_varies() -> None:
    values = {bootstrap.generate_secret() for _ in range(64)}
    assert len(values) == 64
    assert all(HEX64.fullmatch(value) for value in values)


# --- permissions -------------------------------------------------------------------------


def test_files_are_0600_and_new_directory_0700(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    directory = tmp_path / "nested" / "secrets"
    assert _run(directory, capsys)[0] == 0
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    for path in directory.iterdir():
        info = path.lstat()
        assert stat.S_ISREG(info.st_mode)
        assert stat.S_IMODE(info.st_mode) == 0o600, path.name


def test_modes_do_not_depend_on_umask(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    previous = os.umask(0o377)
    try:
        code = main(["--dir", str(tmp_path / "secrets")])
    finally:
        os.umask(previous)
    capsys.readouterr()
    assert code == 0
    assert stat.S_IMODE((tmp_path / "secrets").stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "secrets" / "api_key").stat().st_mode) == 0o600


@pytest.mark.parametrize("mode", [0o700, 0o711, 0o750, 0o755], ids=oct)
def test_existing_directory_mode_left_alone(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    _mkdir(secrets_dir, mode)
    assert _run(secrets_dir, capsys)[0] == 0
    assert stat.S_IMODE(secrets_dir.stat().st_mode) == mode


@pytest.mark.parametrize("mode", [0o770, 0o720, 0o702, 0o777, 0o1777], ids=oct)
def test_directory_writable_by_others_is_refused(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    _mkdir(secrets_dir, mode)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert f"{secrets_dir} is writable by group or others (mode {mode:04o})" in output
    assert list(secrets_dir.iterdir()) == []
    assert stat.S_IMODE(secrets_dir.stat().st_mode) == mode


# --- idempotency and no overwrite --------------------------------------------------------


@pytest.mark.case("OPS-01")
def test_second_run_keeps_everything(secrets_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(secrets_dir, capsys, "--profile", "test")[0] == 0
    before = _contents(secrets_dir)
    inodes = {path.name: path.stat().st_ino for path in secrets_dir.iterdir()}
    code, output = _run(secrets_dir, capsys, "--profile", "test")
    assert code == 0
    assert _contents(secrets_dir) == before
    assert {path.name: path.stat().st_ino for path in secrets_dir.iterdir()} == inodes
    assert "created" not in output.replace("0 created", "")
    for name in TEST_SECRETS:
        assert f"kept     {name}" in output


@pytest.mark.case("OPS-01")
def test_test_profile_after_local_only_adds_missing(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(secrets_dir, capsys)[0] == 0
    before = _contents(secrets_dir)
    code, output = _run(secrets_dir, capsys, "--profile", "test")
    assert code == 0
    after = _contents(secrets_dir)
    assert {name: after[name] for name in before} == before
    assert "2 created, 7 kept" in output


@pytest.mark.case("SEC-09", "OPS-01")
@pytest.mark.parametrize("mode", [0o600, 0o400], ids=oct)
def test_existing_valid_file_is_never_rewritten(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    _mkdir(secrets_dir)
    original = VALID.upper().encode() + b"\r\n \t"
    _put(secrets_dir / "webhook_key", original, mode)
    code, output = _run(secrets_dir, capsys)
    assert code == 0
    assert (secrets_dir / "webhook_key").read_bytes() == original
    assert stat.S_IMODE((secrets_dir / "webhook_key").stat().st_mode) == mode
    assert "kept     webhook_key" in output
    assert "created  api_key" in output
    _assert_no_values(output, secrets_dir)


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    "mode", [0o640, 0o604, 0o644, 0o660, 0o620, 0o602, 0o610, 0o601, 0o666], ids=oct
)
def test_existing_file_open_to_others_is_refused(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "db_worker_password", VALID, mode)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert f"db_worker_password: permissions {mode:04o} give group or others access" in output
    assert VALID not in output
    assert [path.name for path in secrets_dir.iterdir()] == ["db_worker_password"]
    assert (secrets_dir / "db_worker_password").read_text() == VALID
    assert stat.S_IMODE((secrets_dir / "db_worker_password").stat().st_mode) == mode


def test_unrelated_files_are_ignored(secrets_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "README", "not a secret\n")
    assert _run(secrets_dir, capsys)[0] == 0
    assert (secrets_dir / "README").read_text() == "not a secret\n"


# --- malformed and unexpected entries ----------------------------------------------------


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    "content",
    [
        b"",
        b"\n",
        VALID[:63].encode(),
        (VALID + "0").encode(),
        (VALID[:63] + "g").encode(),
        b" " + VALID.encode(),
        VALID.encode() + b"\nextra",
        VALID[:62].encode() + "é".encode(),
        b"\x00" * 64,
        VALID.encode() + b" " * 1024,
        b"secret-password",
    ],
    ids=[
        "empty",
        "newline-only",
        "63-chars",
        "65-chars",
        "non-hex",
        "leading-space",
        "second-line",
        "non-ascii",
        "nul-bytes",
        "oversized",
        "plain-password",
    ],
)
def test_malformed_existing_file_fails_without_writing(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], content: bytes
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "db_api_password", content)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "db_api_password" in output
    assert "malformed" in output
    assert "secret-password" not in output
    assert [path.name for path in secrets_dir.iterdir()] == ["db_api_password"]
    assert (secrets_dir / "db_api_password").read_bytes() == content


def test_all_malformed_files_reported_together(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "api_key", b"short")
    _put(secrets_dir / "amqp_password", b"short")
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key, amqp_password" in output
    assert "short" not in output


def test_symlinked_secret_is_refused(
    secrets_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "elsewhere"
    target.write_text(VALID)
    _mkdir(secrets_dir)
    (secrets_dir / "api_key").symlink_to(target)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key: exists but is not a regular file" in output
    assert VALID not in output
    assert [path.name for path in secrets_dir.iterdir()] == ["api_key"]


def test_dangling_symlink_is_refused(
    secrets_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mkdir(secrets_dir)
    (secrets_dir / "webhook_key").symlink_to(tmp_path / "missing")
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "webhook_key: exists but is not a regular file" in output
    assert not (tmp_path / "missing").exists()


def test_directory_in_place_of_secret_is_refused(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mkdir(secrets_dir)
    (secrets_dir / "amqp_password").mkdir()
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "amqp_password: exists but is not a regular file" in output


@pytest.mark.timeout(10)
def test_fifo_in_place_of_secret_is_refused_without_blocking(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mkdir(secrets_dir)
    os.mkfifo(secrets_dir / "api_key", 0o600)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key: exists but is not a regular file" in output
    assert [path.name for path in secrets_dir.iterdir()] == ["api_key"]


def test_open_errors_other_than_symlink_are_reported(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "api_key", VALID)
    real_open = os.open

    def deny_reads(path: str | os.PathLike[str], flags: int, mode: int = 0o777) -> int:
        if flags & os.O_NONBLOCK:
            raise PermissionError(13, "Permission denied", str(path))
        return real_open(path, flags, mode)

    monkeypatch.setattr(os, "open", deny_reads)
    code = main(["--dir", str(secrets_dir)])
    monkeypatch.undo()
    output = capsys.readouterr().err
    assert code == 1
    assert "Permission denied" in output
    assert VALID not in output


def test_target_that_is_a_file_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "secrets"
    target.write_text("x")
    code, output = _run(target, capsys)
    assert code == 1
    assert "exists and is not a directory" in output


def test_os_errors_become_exit_code_1(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (tmp_path / "file").write_text("x")
    code, output = _run(tmp_path / "file" / "secrets", capsys)
    assert code == 1
    assert output.startswith("bootstrap: error:")


# --- distinctness ------------------------------------------------------------------------


@pytest.mark.case("SEC-09")
def test_duplicate_generated_values_fail_without_writing(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(bootstrap, "generate_secret", lambda: VALID)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key and webhook_key" in output
    assert VALID not in output
    assert list(secrets_dir.iterdir()) == []


@pytest.mark.case("SEC-09")
def test_existing_api_key_equal_to_webhook_key_fails(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "api_key", VALID)
    _put(secrets_dir / "webhook_key", VALID.upper() + "\n")
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "identical: api_key and webhook_key" in output
    assert VALID not in output.lower()
    assert sorted(path.name for path in secrets_dir.iterdir()) == ["api_key", "webhook_key"]


def test_generated_value_equal_to_existing_fails(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _mkdir(secrets_dir)
    _put(secrets_dir / "db_admin_password", _hex(1))
    fresh = iter([_hex(1), *(_hex(byte) for byte in range(2, 10))])
    monkeypatch.setattr(bootstrap, "generate_secret", lambda: next(fresh))
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key and db_admin_password" in output
    assert [path.name for path in secrets_dir.iterdir()] == ["db_admin_password"]


def test_every_equal_pair_is_named(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    fresh = iter([_hex(1), _hex(2), _hex(1), _hex(3), _hex(2), _hex(4), _hex(5), _hex(6)])
    monkeypatch.setattr(bootstrap, "generate_secret", lambda: next(fresh))
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "api_key and db_admin_password, webhook_key and db_api_password" in output


# --- write failures and read-back --------------------------------------------------------


def test_failed_write_leaves_no_partial_file(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0

    def flaky_write(fd: int, data: bytes) -> None:
        nonlocal calls
        calls += 1
        if calls == 3:
            os.write(fd, data[:10])
            raise OSError(28, "No space left on device")
        os.write(fd, data)

    monkeypatch.setattr(bootstrap, "_write_all", flaky_write)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "No space left on device" in output
    assert sorted(path.name for path in secrets_dir.iterdir()) == ["api_key", "webhook_key"]

    monkeypatch.undo()
    code, output = _run(secrets_dir, capsys)
    assert code == 0
    assert "2 kept" in output


def test_secret_is_never_visible_under_its_name_while_being_written(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # A run killed between creating the file and writing it must not leave an empty or partial
    # file under the final name: the next run would refuse it as malformed.
    visible_while_writing: list[set[str]] = []
    real_write = bootstrap._write_all

    def watching_write(fd: int, data: bytes) -> None:
        visible_while_writing.append({p.name for p in secrets_dir.iterdir()} & set(LOCAL_SECRETS))
        real_write(fd, data)

    monkeypatch.setattr(bootstrap, "_write_all", watching_write)
    code, _ = _run(secrets_dir, capsys)
    assert code == 0
    # The n-th value is written while exactly the n−1 finished secrets are visible.
    assert [len(names) for names in visible_while_writing] == list(range(len(LOCAL_SECRETS)))
    assert sorted(p.name for p in secrets_dir.iterdir()) == sorted(LOCAL_SECRETS)


def test_entry_appearing_meanwhile_is_neither_replaced_nor_left_with_debris(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    planted = secrets_dir / LOCAL_SECRETS[0]
    real_write = bootstrap._write_all

    def racing_write(fd: int, data: bytes) -> None:
        if not planted.exists():
            _put(planted, VALID)  # another writer wins the name after the check
        real_write(fd, data)

    monkeypatch.setattr(bootstrap, "_write_all", racing_write)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "File exists" in output
    assert planted.read_text() == VALID
    assert [p.name for p in secrets_dir.iterdir()] == [planted.name]


@pytest.mark.parametrize("error", [errno.EPERM, errno.EOPNOTSUPP, errno.ENOSYS])
def test_filesystem_without_hard_links_falls_back_to_writing_in_place(
    secrets_dir: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    error: int,
) -> None:
    def no_links(*args: object, **kwargs: object) -> None:
        raise OSError(error, os.strerror(error))

    monkeypatch.setattr(os, "link", no_links)
    code, _ = _run(secrets_dir, capsys)
    assert code == 0
    contents = _contents(secrets_dir)
    assert sorted(contents) == sorted(LOCAL_SECRETS)
    assert all(HEX64.fullmatch(raw.decode()) for raw in contents.values())


def test_partial_files_of_a_killed_run_are_removed(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    _mkdir(secrets_dir)
    outside = tmp_path / "outside"
    _put(outside, VALID)
    leftovers = [
        f".api_key.{secrets.token_hex(8)}.partial",  # complete value, never linked
        f".webhook_key.{secrets.token_hex(8)}.partial",
        f".db_diag_password.{secrets.token_hex(8)}.partial",
    ]
    for name in leftovers[:2]:
        _put(secrets_dir / name, VALID[:20])
    (secrets_dir / leftovers[2]).symlink_to(outside)  # unlinked, never followed
    kept = [
        f".db_test_password.{secrets.token_hex(8)}.partial",  # not a secret of this profile
        ".api_key.partial",
        f".api_key.{secrets.token_hex(8).upper()}.partial",
        f".api_key.{secrets.token_hex(7)}.partial",
        f"api_key.{secrets.token_hex(8)}.partial",
        f".api_key.{secrets.token_hex(8)}.partial.bak",
    ]
    for name in kept:
        _put(secrets_dir / name, "x")
    # Not files: not made by bootstrap, so left alone rather than failing the run.
    directory = f".db_api_password.{secrets.token_hex(8)}.partial"
    (secrets_dir / directory).mkdir()
    fifo = f".db_worker_password.{secrets.token_hex(8)}.partial"
    os.mkfifo(secrets_dir / fifo)
    kept += [directory, fifo]

    code, output = _run(secrets_dir, capsys)

    assert code == 0
    assert f"{len(LOCAL_SECRETS)} created" in output
    assert sorted(p.name for p in secrets_dir.iterdir()) == sorted([*LOCAL_SECRETS, *kept])
    assert outside.read_text() == VALID


def test_partial_files_are_removed_even_when_nothing_is_missing(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(secrets_dir, capsys)[0] == 0
    leftover = secrets_dir / f".amqp_password.{secrets.token_hex(8)}.partial"
    _put(leftover, VALID)

    code, output = _run(secrets_dir, capsys)

    assert code == 0
    assert f"0 created, {len(LOCAL_SECRETS)} kept" in output
    assert not leftover.exists()


def test_other_link_errors_are_reported_without_debris(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_link(*args: object, **kwargs: object) -> None:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(os, "link", broken_link)
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "Input/output error" in output
    assert list(secrets_dir.iterdir()) == []


def test_short_writes_are_completed(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    real_write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: real_write(fd, bytes(data[:5])))
    code = main(["--dir", str(secrets_dir)])
    monkeypatch.undo()
    capsys.readouterr()
    assert code == 0
    assert all(len(raw) == 64 for raw in _contents(secrets_dir).values())


def test_read_back_detects_corrupted_write(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(bootstrap, "_write_all", lambda fd, data: os.write(fd, b"zz"))
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "malformed" in output


def test_read_back_detects_changed_value(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    counter = iter(range(1, 100))
    monkeypatch.setattr(
        bootstrap, "_write_all", lambda fd, data: os.write(fd, _hex(next(counter)).encode())
    )
    code, output = _run(secrets_dir, capsys)
    assert code == 1
    assert "changed while bootstrapping" in output


def test_directory_fsync_failure_is_tolerated(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    real_fsync = os.fsync

    def fsync(fd: int) -> None:
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(22, "Invalid argument")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    code = main(["--dir", str(secrets_dir)])
    monkeypatch.undo()
    capsys.readouterr()
    assert code == 0


# --- output never contains values --------------------------------------------------------


@pytest.mark.case("SEC-09")
def test_output_contains_no_secret_values(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, first = _run(secrets_dir, capsys, "--profile", "test")
    assert code == 0
    code, second = _run(secrets_dir, capsys, "--profile", "test")
    assert code == 0
    output = first + second
    _assert_no_values(output, secrets_dir)
    assert not re.search(r"[0-9a-fA-F]{16}", output.replace(str(secrets_dir), ""))


def test_secret_repr_hides_key() -> None:
    secret = bootstrap.Secret("api_key", created=True, key=bytes.fromhex(VALID))
    assert VALID not in repr(secret)
    assert "api_key" in repr(secret)


# --- parsing -----------------------------------------------------------------------------


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    "raw", [VALID.encode(), VALID.upper().encode(), VALID.encode() + b"\n", VALID.encode() + b" \t"]
)
def test_parse_secret_accepts_hex_and_strips_trailing_whitespace(raw: bytes) -> None:
    assert parse_secret(raw) == bytes.fromhex(VALID)


def test_parse_secret_size_boundary() -> None:
    padded = VALID.encode() + b" " * (bootstrap.MAX_FILE_BYTES - 64)
    assert parse_secret(padded) == bytes.fromhex(VALID)
    assert parse_secret(padded + b" ") is None


# --- command line ------------------------------------------------------------------------


def test_directory_and_profile_from_environment(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("SECRETS_PROFILE", "test")
    assert main([]) == 0
    assert "(profile test)" in capsys.readouterr().out
    assert len(list(secrets_dir.iterdir())) == len(TEST_SECRETS)


def test_arguments_override_environment(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path / "from-env"))
    monkeypatch.setenv("SECRETS_PROFILE", "test")
    assert _run(tmp_path / "from-arg", capsys, "--profile", "local")[0] == 0
    assert not (tmp_path / "from-env").exists()
    assert len(list((tmp_path / "from-arg").iterdir())) == len(LOCAL_SECRETS)


def test_empty_directory_variable_counts_as_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRETS_DIR", "")
    assert bootstrap._parser().parse_args([]).dir == "/secrets"


@pytest.mark.parametrize("value", ["", "secrets", "./secrets", "../secrets", ".secrets"])
def test_empty_or_relative_dir_argument_is_usage_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    workdir = tmp_path / "cwd"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    with pytest.raises(SystemExit) as exc_info:
        main(["--dir", value])
    assert exc_info.value.code == 2
    assert "--dir must be an absolute path" in capsys.readouterr().err
    assert list(tmp_path.rglob("*")) == [workdir]


def test_relative_directory_variable_is_usage_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SECRETS_DIR", "secrets")
    with pytest.raises(SystemExit) as exc_info:
        main([])
    assert exc_info.value.code == 2
    assert "--dir must be an absolute path" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


def test_default_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SECRETS_DIR", raising=False)
    monkeypatch.delenv("SECRETS_PROFILE", raising=False)
    args = bootstrap._parser().parse_args([])
    assert args.dir == "/secrets"
    assert args.profile == "local"


def test_unknown_profile_argument_is_usage_error(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--dir", str(secrets_dir), "--profile", "prod"])
    assert exc_info.value.code == 2
    assert not secrets_dir.exists()
    capsys.readouterr()


def test_unknown_profile_from_environment_is_usage_error(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SECRETS_PROFILE", "prod")
    with pytest.raises(SystemExit) as exc_info:
        main(["--dir", str(secrets_dir)])
    assert exc_info.value.code == 2
    assert "unknown profile 'prod'" in capsys.readouterr().err
    assert not secrets_dir.exists()


@pytest.mark.case("OPS-01")
def test_runs_as_standalone_script(tmp_path: Path) -> None:
    script = Path(bootstrap.__file__).resolve()
    command = [sys.executable, "-I", str(script), "--dir", str(tmp_path / "secrets")]
    first = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, check=False)
    assert first.returncode == 0, first.stderr
    assert "8 created, 0 kept" in first.stdout
    second = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, check=False)
    assert second.returncode == 0, second.stderr
    assert "0 created, 8 kept" in second.stdout
    assert first.stderr == second.stderr == ""
