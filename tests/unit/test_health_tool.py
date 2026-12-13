"""``python -m payments.tools.health api|worker`` (spec §8.1, §3.5; OPS-09 in-process part)."""

from __future__ import annotations

import io
import os
import socket
import subprocess
import sys
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from payments.tools import health
from payments.tools.health import check_api, check_worker, main
from payments.worker.heartbeat import Beat, Heartbeat, Record, write_atomically

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
API_KEY = "a1" * 32
INTERVAL = 5.0


@dataclass
class Clock:
    now: float = 5000.0

    def __call__(self) -> float:
        return self.now


def write(path: Path, record: Record) -> None:
    write_atomically(path, record.to_bytes())


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "worker-heartbeat.json"


# --- worker ---------------------------------------------------------------------------------


def test_fresh_heartbeat_is_healthy(path: Path) -> None:
    clock = Clock()
    write(path, Record(Beat(clock.now - 1, 0.0), ()))
    assert check_worker(path, INTERVAL, clock=clock) == health.Verdict(True, "worker: ok")


def test_age_limit_is_three_intervals_inclusive(path: Path) -> None:
    clock = Clock()
    write(path, Record(Beat(clock.now - 15.0, 0.0), ()))
    assert check_worker(path, INTERVAL, clock=clock).healthy
    clock.now += 0.1
    verdict = check_worker(path, INTERVAL, clock=clock)
    assert verdict == health.Verdict(False, "worker: heartbeat is 15.1 s old (limit 15 s)")


def test_beat_from_another_clock_is_unhealthy(path: Path) -> None:
    clock = Clock()
    write(path, Record(Beat(clock.now + 1, 0.0), ()))
    assert check_worker(path, INTERVAL, clock=clock) == health.Verdict(
        False, "worker: heartbeat from another clock"
    )


def test_no_beat_yet(path: Path) -> None:
    write(path, Record(None, ()))
    assert check_worker(path, INTERVAL) == health.Verdict(False, "worker: no beat yet")


def test_missing_file(path: Path) -> None:
    assert check_worker(path, INTERVAL) == health.Verdict(False, "worker: no heartbeat file")


def test_unreadable_file(path: Path) -> None:
    path.mkdir()
    assert check_worker(path, INTERVAL) == health.Verdict(
        False, "worker: heartbeat file unreadable (IsADirectoryError)"
    )


@pytest.mark.parametrize("data", [b"", b"ok", b'{"version":1,"beat":null}', b"\x00" * 10_000])
def test_foreign_file(path: Path, data: bytes) -> None:
    path.write_bytes(data)
    assert check_worker(path, INTERVAL) == health.Verdict(False, "worker: heartbeat file invalid")


@pytest.mark.case("OPS-09")
def test_stopped_publisher_loop_fails_the_check_with_a_diagnosis(path: Path) -> None:
    clock = Clock()
    heartbeat = Heartbeat(path, INTERVAL, clock=clock, wall=lambda: 0.0)
    heartbeat.register("publisher", 10)
    heartbeat.register("subscriber", 30, probe=lambda: True)
    heartbeat.beat()
    assert check_worker(path, INTERVAL, clock=clock).healthy

    # The Publisher loop stops ticking; the process and its subscription stay alive.
    for _ in range(3):
        clock.now += INTERVAL
        heartbeat.beat()
    assert check_worker(path, INTERVAL, clock=clock) == health.Verdict(
        False, "worker: stalled: publisher"
    )


@pytest.mark.case("OPS-09")
def test_stuck_writer_goes_stale(path: Path) -> None:
    clock = Clock()
    heartbeat = Heartbeat(path, INTERVAL, clock=clock, wall=lambda: 0.0)
    heartbeat.register("publisher", 10)
    heartbeat.beat()
    # The event loop is blocked: nothing writes the file any more.
    clock.now += 3 * INTERVAL + 1
    verdict = check_worker(path, INTERVAL, clock=clock)
    assert not verdict.healthy
    assert verdict.message.startswith("worker: heartbeat is 16.0 s old")


# --- api ------------------------------------------------------------------------------------


@dataclass
class Seen:
    status: int = 200
    requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list)


@pytest.fixture
def api() -> Iterator[tuple[int, Seen]]:
    seen = Seen()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.requests.append((self.command, self.path, dict(self.headers.items())))
            body = b'{"status":"ok"}'
            self.send_response(seen.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1], seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def test_ready_api_is_healthy_and_the_key_is_sent(api: tuple[int, Seen]) -> None:
    port, seen = api
    assert check_api("127.0.0.1", port, API_KEY) == health.Verdict(True, "api: ok")
    ((method, target, headers),) = seen.requests
    assert (method, target) == ("GET", "/health/ready")
    assert headers["X-API-Key"] == API_KEY


@pytest.mark.parametrize("status", [503, 401, 500, 204])
def test_any_other_status_is_unhealthy(api: tuple[int, Seen], status: int) -> None:
    port, seen = api
    seen.status = status
    assert check_api("127.0.0.1", port, API_KEY) == health.Verdict(
        False, f"api: not ready (HTTP {status})"
    )


def test_wildcard_bind_address_is_reached_over_loopback(api: tuple[int, Seen]) -> None:
    port, _ = api
    assert check_api("0.0.0.0", port, API_KEY).healthy


@pytest.mark.parametrize(
    ("bind", "target"),
    [("0.0.0.0", "127.0.0.1"), ("", "127.0.0.1"), ("::", "::1"), ("10.1.2.3", "10.1.2.3")],
)
def test_target_host(bind: str, target: str) -> None:
    assert health._target_host(bind) == target


def test_refused_connection_is_unhealthy() -> None:
    verdict = check_api("127.0.0.1", _free_port(), API_KEY)
    assert verdict == health.Verdict(False, "api: unreachable (ConnectionRefusedError)")


@pytest.fixture
def raw_server() -> Iterator[tuple[int, list[bytes]]]:
    """Accepts one connection and answers with the queued bytes, or nothing at all."""
    replies: list[bytes] = []
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    done = threading.Event()

    def serve() -> None:
        connection, _ = listener.accept()
        with connection:
            connection.recv(4096)
            for reply in replies:
                connection.sendall(reply)
            if not replies:
                done.wait(5)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1], replies
    finally:
        done.set()
        thread.join()
        listener.close()


def test_silent_api_times_out(raw_server: tuple[int, list[bytes]]) -> None:
    port, _ = raw_server
    verdict = check_api("127.0.0.1", port, API_KEY, timeout=0.2)
    assert verdict == health.Verdict(False, "api: unreachable (TimeoutError)")


def test_garbage_answer_is_unhealthy(raw_server: tuple[int, list[bytes]]) -> None:
    port, replies = raw_server
    replies.append(b"SSH-2.0-OpenSSH\r\n")
    verdict = check_api("127.0.0.1", port, API_KEY, timeout=2)
    assert verdict == health.Verdict(False, "api: unreachable (BadStatusLine)")


# --- command line ---------------------------------------------------------------------------


def run_main(*argv: str) -> tuple[int, str]:
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


def test_main_worker(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    monkeypatch.setenv("HEARTBEAT_PATH", str(path))
    monkeypatch.setenv("HEARTBEAT_INTERVAL_SECONDS", "2")
    assert run_main("worker") == (1, "worker: no heartbeat file\n")
    Heartbeat(path, 2).beat()
    assert run_main("worker") == (0, "worker: ok\n")


@pytest.mark.parametrize(
    ("variable", "value", "error"),
    [("HEARTBEAT_INTERVAL_SECONDS", "0", "ValidationError"), ("AMQP_USER", "guest", "ConfigError")],
)
def test_main_worker_configuration_error(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str, error: str
) -> None:
    monkeypatch.setenv(variable, value)
    assert run_main("worker") == (1, f"worker: configuration error ({error})\n")


def test_main_api(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, api: tuple[int, Seen]) -> None:
    port, seen = api
    (tmp_path / "api_key").write_text(API_KEY + "\n")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    monkeypatch.setenv("API_HOST", "0.0.0.0")
    monkeypatch.setenv("API_PORT", str(port))
    code, output = run_main("api")
    assert (code, output) == (0, "api: ok\n")
    assert seen.requests[0][2]["X-API-Key"] == API_KEY
    seen.status = 503
    code, output = run_main("api")
    assert (code, output) == (1, "api: not ready (HTTP 503)\n")
    assert API_KEY not in output


def test_main_api_without_key(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    assert run_main("api") == (1, "api: configuration error (ConfigError)\n")


def test_main_api_invalid_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_PORT", "0")
    assert run_main("api") == (1, "api: configuration error (ValidationError)\n")


@pytest.mark.parametrize("argv", [[], ["db"], ["api", "worker"]])
def test_main_rejects_other_targets(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(argv)
    assert exit_info.value.code == 2
    capsys.readouterr()


def test_main_prints_to_stdout_by_default(
    monkeypatch: pytest.MonkeyPatch, path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("HEARTBEAT_PATH", str(path))
    assert main(["worker"]) == 1
    assert capsys.readouterr().out == "worker: no heartbeat file\n"


def test_module_entry_point(path: Path) -> None:
    env = {**os.environ, "HEARTBEAT_PATH": str(path), "HEARTBEAT_INTERVAL_SECONDS": "5"}
    command = [sys.executable, "-m", "payments.tools.health", "worker"]
    stale = subprocess.run(command, env=env, cwd=ROOT, capture_output=True, check=False)
    assert (stale.returncode, stale.stdout) == (1, b"worker: no heartbeat file\n")
    Heartbeat(path, 5).beat()
    fresh = subprocess.run(command, env=env, cwd=ROOT, capture_output=True, check=False)
    assert (fresh.returncode, fresh.stdout, fresh.stderr) == (0, b"worker: ok\n", b"")
