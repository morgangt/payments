"""Container healthchecks: ``python -m payments.tools.health api|worker`` (spec §8.1).

``api``    GET ``/health/ready`` on the API's own port with the key from
           ``/run/secrets/api_key`` (every route is authenticated, health included, §3.1);
           healthy on HTTP 200 only.
``worker`` the heartbeat file (``HEARTBEAT_PATH``) is fresh: its beat is at most three
           heartbeat intervals old and no component is reported stalled (§8.4, OPS-09).

Exit code 0 when healthy, 1 otherwise. One line of output that Docker keeps in the health
log; it never contains the key, a URL with credentials or an exception message, only the
exception type. Standard library only, so the check costs no more than an interpreter start.
"""

from __future__ import annotations

import argparse
import http.client
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TextIO

from pydantic import ValidationError

from payments.settings import ApiSettings, ConfigError, WorkerSettings
from payments.worker.heartbeat import InvalidRecord, max_age, read_record

READY_PATH: Final = "/health/ready"
API_TIMEOUT_SECONDS: Final = 3.0  # the ready check bounds itself at 1 s; compose waits 5 s
MAX_BODY_BYTES: Final = 1024
# A wildcard bind address is reached over loopback from inside the container.
_LOOPBACK: Final = {"0.0.0.0": "127.0.0.1", "::": "::1", "": "127.0.0.1"}  # noqa: S104


@dataclass(frozen=True, slots=True)
class Verdict:
    healthy: bool
    message: str


def check_worker(
    path: Path, interval: float, *, clock: Callable[[], float] = time.monotonic
) -> Verdict:
    """Fresh beat and no stalled component; a missing or foreign file is unhealthy."""
    try:
        record = read_record(path)
    except FileNotFoundError:
        return Verdict(False, "worker: no heartbeat file")
    except OSError as exc:
        return Verdict(False, f"worker: heartbeat file unreadable ({type(exc).__name__})")
    except InvalidRecord:
        return Verdict(False, "worker: heartbeat file invalid")
    if record.stalled:
        return Verdict(False, f"worker: stalled: {', '.join(record.stalled)}")
    if record.beat is None:
        return Verdict(False, "worker: no beat yet")
    age = clock() - record.beat.monotonic
    limit = max_age(interval)
    if age < 0:
        # Written against another boot's clock: says nothing about this process.
        return Verdict(False, "worker: heartbeat from another clock")
    if age > limit:
        return Verdict(False, f"worker: heartbeat is {age:.1f} s old (limit {limit:g} s)")
    return Verdict(True, "worker: ok")


def _target_host(bind_host: str) -> str:
    return _LOOPBACK.get(bind_host, bind_host)


def check_api(
    host: str, port: int, api_key: str, *, timeout: float = API_TIMEOUT_SECONDS
) -> Verdict:
    """``GET /health/ready``; 200 is healthy, any other status or a transport error is not."""
    connection = http.client.HTTPConnection(_target_host(host), port, timeout=timeout)
    try:
        connection.request(
            "GET",
            READY_PATH,
            headers={"X-API-Key": api_key, "Accept": "application/json", "Connection": "close"},
        )
        response = connection.getresponse()
        response.read(MAX_BODY_BYTES)
    except (OSError, http.client.HTTPException) as exc:
        return Verdict(False, f"api: unreachable ({type(exc).__name__})")
    finally:
        connection.close()
    if response.status != 200:
        return Verdict(False, f"api: not ready (HTTP {response.status})")
    return Verdict(True, "api: ok")


def _api() -> Verdict:
    try:
        settings = ApiSettings()
        api_key = settings.load_api_key()
    except (ConfigError, ValidationError) as exc:
        return Verdict(False, f"api: configuration error ({type(exc).__name__})")
    return check_api(settings.api_host, settings.api_port, api_key.get_secret_value())


def _worker() -> Verdict:
    try:
        settings = WorkerSettings()
    except (ConfigError, ValidationError) as exc:
        return Verdict(False, f"worker: configuration error ({type(exc).__name__})")
    return check_worker(settings.heartbeat_path, settings.heartbeat_interval_seconds)


_CHECKS: Final = {"api": _api, "worker": _worker}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m payments.tools.health", description="Container healthcheck."
    )
    parser.add_argument("target", choices=sorted(_CHECKS))
    return parser


def main(argv: Sequence[str] | None = None, *, out: TextIO | None = None) -> int:
    args = _parser().parse_args(argv)
    verdict = _CHECKS[args.target]()
    print(verdict.message, file=out or sys.stdout)
    return 0 if verdict.healthy else 1


if __name__ == "__main__":
    sys.exit(main())
