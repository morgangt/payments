"""Local CLI of the mock; works on the SQLite file directly, never over HTTP (spec §7.1).

Run inside the mock container (``docker compose exec webhook-mock python -m webhook_mock.cli``)::

    next --status 500 --times 2         # the next two authentic calls get 500, no effect
    next --status 204                   # a 2xx: the event is recorded, reply is 204
    next --accept-then-fail             # record the event, then reply 500 (lost response)
    next --drop --delay 1               # count the call, close the connection after 1 s
    queue | clear                       # list / drop pending scripted responses
    event <event_id> | stats            # the same JSON as the /internal routes
    health                              # GET /health on the local port (healthcheck)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any, Final, TextIO
from uuid import UUID

from webhook_mock.config import DEFAULT_PORT, MockSettings
from webhook_mock.store import MAX_SCRIPTED_DELAY_SECONDS, Mode, Scripted, Store

MAX_TIMES: Final = 100
HEALTH_TIMEOUT_SECONDS: Final = 2.0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m webhook_mock.cli", description=__doc__)
    parser.add_argument("--db", type=Path, help="SQLite file (default: MOCK_DB_PATH)")
    commands = parser.add_subparsers(dest="command", required=True)

    scripted = commands.add_parser("next", help="queue the next scripted response(s)")
    mode = scripted.add_mutually_exclusive_group()
    mode.add_argument("--drop", action="store_true", help="close the connection, no reply")
    mode.add_argument(
        "--accept-then-fail",
        action="store_true",
        help="record the event, then reply with --status (default 500)",
    )
    scripted.add_argument("--status", type=int, help="HTTP status 200..599")
    scripted.add_argument("--times", type=int, default=1, help=f"1..{MAX_TIMES} (default 1)")
    scripted.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help=f"seconds before replying, 0..{MAX_SCRIPTED_DELAY_SECONDS:g}",
    )

    commands.add_parser("queue", help="list pending scripted responses")
    commands.add_parser("clear", help="remove all pending scripted responses")
    event = commands.add_parser("event", help="show the counters of one event")
    event.add_argument("event_id", type=UUID)
    commands.add_parser("stats", help="show the totals")
    commands.add_parser("health", help="probe GET /health on the local port")
    return parser


def _scripted(args: argparse.Namespace) -> Scripted:
    if args.drop:
        return Scripted(Mode.DROP, args.status, args.delay)
    if args.accept_then_fail:
        status = 500 if args.status is None else args.status
        return Scripted(Mode.ACCEPT_THEN_FAIL, status, args.delay)
    return Scripted(Mode.RESPOND, args.status, args.delay)


def _scripted_json(scripted: Scripted) -> dict[str, Any]:
    return {
        "mode": scripted.mode.value,
        "status": scripted.status,
        "delay_seconds": scripted.delay_seconds,
    }


def _health(env: Mapping[str, str]) -> int:
    port = int(env.get("MOCK_PORT", str(DEFAULT_PORT)))
    url = f"http://127.0.0.1:{port}/health"
    try:
        with urllib.request.urlopen(url, timeout=HEALTH_TIMEOUT_SECONDS) as response:
            return 0 if response.status == 200 else 1
    except urllib.error.URLError, OSError:
        return 1


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    out: TextIO | None = None,
) -> int:
    source = os.environ if env is None else env
    stdout = sys.stdout if out is None else out
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "health":
        return _health(source)

    store = Store(args.db if args.db is not None else MockSettings.from_env(source).db_path)
    store.initialize()
    payload: Any
    if args.command == "next":
        if not 1 <= args.times <= MAX_TIMES:
            parser.error(f"--times must be within 1..{MAX_TIMES}")
        try:
            scripted = _scripted(args)
        except ValueError as exc:
            parser.error(str(exc))
        store.push_scripted(scripted, times=args.times)
        payload = {"queued": args.times, **_scripted_json(scripted)}
    elif args.command == "queue":
        payload = [_scripted_json(item) for item in store.pending_scripted()]
    elif args.command == "clear":
        payload = {"cleared": store.clear_scripted()}
    elif args.command == "event":
        view = store.event(str(args.event_id))
        if view is None:
            stdout.write(json.dumps({"error": "not_found"}) + "\n")
            return 1
        payload = asdict(view)
    else:
        stats = store.stats()
        payload = {**asdict(stats), "rejected_total": stats.rejected_total}
    stdout.write(json.dumps(payload, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
