"""One-shot secret generator for the Compose stacks (spec §8.1 ``bootstrap``, §8.2).

Runs in a container with ``network_mode: none`` where only the secrets directory is writable::

    python tools/bootstrap.py --dir /secrets                  # .secrets/ for compose.yaml
    python tools/bootstrap.py --dir /secrets --profile test   # .secrets-test/ for compose.test.yaml

The directory (absolute) and profile may also come from ``SECRETS_DIR`` and
``SECRETS_PROFILE``; an empty variable counts as unset.

Every secret is 32 bytes from the OS CSPRNG written as 64 lowercase hex characters without a
trailing newline, one file per secret, mode 0600. Missing files are created; existing files are
never rewritten, only validated (readers strip trailing whitespace, so a stray newline is fine).
A new file appears under its name only once it is complete: it is written and flushed under a
hidden temporary name and then hard-linked into place, so a run killed half-way leaves at most
a stray ``.<name>.<random>.partial`` that nothing reads, never a truncated secret; the next run
removes such leftovers of its profile's secrets first. Where the filesystem has no hard links,
the file is written in place: a run killed then leaves a truncated file that the next run
refuses as malformed.
The run fails when a file is malformed or open to group/others, when the directory is writable
by group/others, or when two secrets are equal: in particular the API key and
the webhook signing key, which no runtime container can compare (§8.2). Values never reach the
output; the summary names files only. Pure standard library, so the image needs only Python.
"""

from __future__ import annotations

import argparse
import contextlib
import errno
import hmac
import os
import re
import secrets
import stat
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from itertools import combinations
from pathlib import Path
from typing import Final

SECRET_BYTES: Final = 32
FILE_MODE: Final = 0o600
DIR_MODE: Final = 0o700
DEFAULT_DIR: Final = "/secrets"
DIR_ENV: Final = "SECRETS_DIR"
PROFILE_ENV: Final = "SECRETS_PROFILE"
# 64 hex characters plus any reasonable trailing whitespace; anything bigger is not a secret.
MAX_FILE_BYTES: Final = 1024

_SHARED_SECRETS: Final = (
    "api_key",
    "webhook_key",
    "db_admin_password",
    "db_migrator_password",
    "db_api_password",
    "db_worker_password",
    "amqp_password",
)
# The local stack also has the read-only diagnostics role (payments_diag).
LOCAL_SECRETS: Final = (*_SHARED_SECRETS, "db_diag_password")
# The test stack additionally needs the test database role and the test broker account.
TEST_SECRETS: Final = (*_SHARED_SECRETS, "db_test_password", "amqp_test_password")
PROFILES: Final[Mapping[str, tuple[str, ...]]] = {"local": LOCAL_SECRETS, "test": TEST_SECRETS}

_HEX_RE: Final = re.compile(rb"[0-9a-fA-F]{64}")
_GROUP_OTHER: Final = 0o077
_GROUP_OTHER_WRITE: Final = stat.S_IWGRP | stat.S_IWOTH
_PARTIAL_SUFFIX: Final = ".partial"
# What _create names its temporary file: a dot, the secret's name, 16 hex characters.
_PARTIAL_RE: Final = re.compile(r"\.(?P<name>[a-z_]+)\.[0-9a-f]{16}" + re.escape(_PARTIAL_SUFFIX))
# A filesystem without hard links (some bind mounts of desktop Docker) answers with these.
_NO_HARD_LINKS: Final = frozenset({errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS})
_NEW_FILE: Final = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC


class BootstrapError(Exception):
    """Fatal problem. The message names files, never secret values."""


@dataclass(frozen=True, slots=True)
class Secret:
    """Outcome for one file; the key is kept out of ``repr`` so it cannot leak into logs."""

    name: str
    created: bool
    key: bytes = field(repr=False)


def generate_secret() -> str:
    """32 random bytes from the OS CSPRNG as 64 lowercase hex characters."""
    return secrets.token_bytes(SECRET_BYTES).hex()


def parse_secret(raw: bytes) -> bytes | None:
    """Key bytes of a secret file's content, or ``None`` if it is not 64 hex characters.

    Trailing whitespace is stripped exactly as the readers do (§8.2); leading whitespace,
    non-ASCII bytes and oversized files are rejected.
    """
    if len(raw) > MAX_FILE_BYTES:
        return None
    stripped = raw.rstrip()
    if _HEX_RE.fullmatch(stripped) is None:
        return None
    return bytes.fromhex(stripped.decode("ascii"))


def _prepare_directory(directory: Path) -> None:
    """Create the secrets directory with mode 0700 if it is missing.

    An existing directory (usually a bind mount) is never changed, but one that group or
    others can write to is refused: they could plant or swap secret files.
    """
    try:
        directory.mkdir(mode=DIR_MODE, parents=True)
    except FileExistsError:
        if not directory.is_dir():
            raise BootstrapError(f"{directory} exists and is not a directory") from None
        mode = stat.S_IMODE(directory.stat().st_mode)
        if mode & _GROUP_OTHER_WRITE:
            raise BootstrapError(
                f"{directory} is writable by group or others (mode {mode:04o}); "
                "restrict it, for example to 0700"
            ) from None
        return
    directory.chmod(DIR_MODE)  # mkdir's mode is filtered through the umask


def _read_existing(path: Path) -> bytes | None:
    """Content of an existing secret file (at most ``MAX_FILE_BYTES + 1`` bytes) or ``None``.

    Symlinks, directories, FIFOs and other non-regular entries are refused, never followed;
    the type is checked on the opened descriptor, so nothing can be swapped in between, and
    ``O_NONBLOCK`` keeps a FIFO from blocking the open. Files readable or writable by group
    or others are refused as well: the secret may already have leaked, so it is not kept.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:  # O_NOFOLLOW hit a symlink
            raise BootstrapError(f"{path.name}: exists but is not a regular file") from None
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise BootstrapError(f"{path.name}: exists but is not a regular file")
        mode = stat.S_IMODE(info.st_mode)
        if mode & _GROUP_OTHER:
            raise BootstrapError(
                f"{path.name}: permissions {mode:04o} give group or others access; "
                "expected 0600 or 0400. The file is not rewritten: check whether the "
                "secret leaked, then chmod 600 it or remove it to regenerate"
            )
        return _read_at_most(fd, MAX_FILE_BYTES + 1)
    finally:
        os.close(fd)


def _read_at_most(fd: int, limit: int) -> bytes:
    data = bytearray()
    while len(data) < limit:
        chunk = os.read(fd, limit - len(data))
        if not chunk:
            break
        data += chunk
    return bytes(data)


def _load(directory: Path, names: Sequence[str]) -> dict[str, bytes]:
    """Validated keys of the files that exist; every malformed file is reported at once."""
    found: dict[str, bytes] = {}
    malformed: list[str] = []
    for name in names:
        raw = _read_existing(directory / name)
        if raw is None:
            continue
        key = parse_secret(raw)
        if key is None:
            malformed.append(name)
        else:
            found[name] = key
    if malformed:
        raise BootstrapError(
            f"malformed secret file(s): {', '.join(malformed)}; expected 64 hex characters. "
            "Fix or remove them; existing files are never overwritten"
        )
    return found


def _ensure_distinct(keys: Mapping[str, bytes]) -> None:
    """All secrets must differ pairwise; names of equal pairs are reported, values are not."""
    equal = [
        f"{first} and {second}"
        for (first, first_key), (second, second_key) in combinations(keys.items(), 2)
        if hmac.compare_digest(first_key, second_key)
    ]
    if equal:
        raise BootstrapError(f"secrets must be distinct; identical: {', '.join(equal)}")


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def _write_new(path: Path, value: str) -> None:
    """Write ``value`` to a new file at ``path`` (never an existing entry), mode 0600 whatever
    the umask, flushed to disk. A partially written file is removed."""
    fd = os.open(path, _NEW_FILE, FILE_MODE)
    try:
        os.fchmod(fd, FILE_MODE)
        _write_all(fd, value.encode("ascii"))
        os.fsync(fd)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    finally:
        os.close(fd)


def _create(path: Path, value: str) -> None:
    """Create one secret file that is complete from the moment its name exists.

    The value goes to a hidden temporary file in the same directory (a random name, so two
    runs never share it), which is then hard-linked to ``path``: ``link`` fails rather than
    replaces an existing entry. Where the filesystem has no hard links the file is written in
    place, as a last resort.
    """
    partial = path.with_name(f".{path.name}.{secrets.token_hex(8)}{_PARTIAL_SUFFIX}")
    try:
        _write_new(partial, value)
        try:
            os.link(partial, path, follow_symlinks=False)
        except OSError as exc:
            if exc.errno not in _NO_HARD_LINKS:
                raise
            _write_new(path, value)
    finally:
        partial.unlink(missing_ok=True)


def _remove_partials(directory: Path, names: Sequence[str]) -> None:
    """Remove the temporary files a killed run left behind, for the secrets of ``names`` only.

    Each holds a full or partial secret value (mode 0600) that nothing will ever read. The
    entry is unlinked, never followed; anything but a file or a symlink under such a name (a
    directory, say) was not made by this script and stays. A run started at the same moment in
    the same directory may lose its temporary file this way; it then fails and can simply be
    run again.
    """
    wanted = set(names)
    for entry in directory.iterdir():
        match = _PARTIAL_RE.fullmatch(entry.name)
        if match is not None and match["name"] in wanted and _file_or_link(entry):
            entry.unlink(missing_ok=True)


def _file_or_link(path: Path) -> bool:
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:  # gone meanwhile
        return False
    return stat.S_ISREG(mode) or stat.S_ISLNK(mode)


def _fsync_directory(directory: Path) -> None:
    """Persist the new directory entries; some filesystems refuse fsync on a directory."""
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        with contextlib.suppress(OSError):
            os.fsync(fd)
    finally:
        os.close(fd)


def bootstrap(directory: Path, names: Sequence[str]) -> list[Secret]:
    """Create the missing secrets in ``directory`` and verify the whole set.

    Temporary files a killed run left behind are removed first. Nothing is written unless
    every existing file is valid and the complete set, including the freshly generated
    values, is pairwise distinct. After writing, the files are read back and must hold
    exactly the expected keys.
    """
    _prepare_directory(directory)
    _remove_partials(directory, names)
    existing = _load(directory, names)
    planned = {name: generate_secret() for name in names if name not in existing}
    expected = {
        name: existing[name] if name in existing else bytes.fromhex(planned[name]) for name in names
    }
    _ensure_distinct(expected)
    for name, value in planned.items():
        _create(directory / name, value)
    if planned:
        _fsync_directory(directory)
    if _load(directory, names) != expected:
        raise BootstrapError("secret files changed while bootstrapping; run it again")
    return [Secret(name, name in planned, expected[name]) for name in names]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bootstrap",
        description="Generate missing secrets; existing files are kept and validated.",
    )
    parser.add_argument(
        "--dir",
        default=os.environ.get(DIR_ENV) or DEFAULT_DIR,  # an empty variable counts as unset
        help=f"absolute path of the secrets directory (env {DIR_ENV}, default {DEFAULT_DIR})",
    )
    parser.add_argument(
        "--profile",
        choices=sorted(PROFILES),
        default=os.environ.get(PROFILE_ENV, "local"),
        help=f"set of secrets to create (env {PROFILE_ENV}, default local)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point: 0 when every secret is present and valid, 1 otherwise."""
    parser = _parser()
    args = parser.parse_args(argv)
    if args.profile not in PROFILES:  # a default from the environment skips ``choices``
        parser.error(f"unknown profile {args.profile!r}; choose from {', '.join(PROFILES)}")
    if not args.dir or not Path(args.dir).is_absolute():  # never fall back to the cwd
        parser.error(f"--dir must be an absolute path, got {args.dir!r}")
    directory = Path(args.dir)
    try:
        results = bootstrap(directory, PROFILES[args.profile])
    except (BootstrapError, OSError) as exc:
        print(f"bootstrap: error: {exc}", file=sys.stderr)
        return 1
    print(f"bootstrap: {directory} (profile {args.profile})")
    for result in results:
        print(f"  {'created' if result.created else 'kept':<8} {result.name}")
    created = sum(result.created for result in results)
    print(f"bootstrap: {created} created, {len(results) - created} kept, all distinct")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
