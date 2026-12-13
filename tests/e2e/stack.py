"""Compose control for the E2E suite (spec §8.3, §8.4; test plan §9.2 level E2E, plan task 7.2).

The suite runs on the host that owns Docker (the CI side of §8.4), never inside the ``qa``
container: it builds the images, starts a project of its own, stops and kills services and tears
everything down. Code inside the containers still never sees the Docker socket.

Every run gets a unique project ``e2e-<8 hex>`` with ``compose.test.yaml`` plus
``tests/e2e/compose.e2e.yaml`` (images tagged for this run only); resources are found by the
``com.docker.compose.project`` label, so nothing of another project is ever touched.

How the suite reaches the services, without publishing any port of the test stack:

* HTTP goes straight to the container addresses on the project's networks (``ingress`` for the
  API, ``delivery`` for the mock). Docker Engine on Linux routes them from the host, internal
  networks included; Docker Desktop does not, so the suite needs a Linux Docker host (CI is one);
* the API key is read once from the ``api`` container (``/run/secrets/api_key`` is owned by uid
  10001 and unreadable for the host user); it is kept in memory and never printed;
* the database is read with ``psql`` inside the ``postgres`` container as ``payments_test``
  (password read there from ``/run/secrets``), ``SET ROLE payments_worker`` and
  ``default_transaction_read_only=on``: the suite can look, not write;
* queue depths come from ``rabbitmqctl`` inside the broker container, deliveries from the mock's
  read-only ``/internal`` routes.

Failures name the command, its exit code and the tail of its error output; secrets never reach
a command line, an environment variable of ``docker`` or a message.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import secrets
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

ROOT: Final = Path(__file__).resolve().parents[2]
TEST_FILE: Final = "compose.test.yaml"
LOCAL_FILE: Final = "compose.yaml"
BOOTSTRAP_FILE: Final = "compose.bootstrap.yaml"
OVERLAY: Final = "tests/e2e/compose.e2e.yaml"
E2E_FILES: Final = (TEST_FILE, OVERLAY)

PROJECT_LABEL: Final = "com.docker.compose.project"
_PROJECT_RE: Final = re.compile(r"e2e-[0-9a-f]{8}(-[a-z]+)?")
_HEX64_RE: Final = re.compile(r"[0-9a-f]{64}")

API_PORT: Final = 8000
MOCK_PORT: Final = 8080
AMQP_VHOST: Final = "payments"
WAIT_TIMEOUT_SECONDS: Final = 180
COMMAND_TIMEOUT_SECONDS: Final = 300.0
BUILD_TIMEOUT_SECONDS: Final = 1200.0
STOP_TIMEOUT_SECONDS: Final = 40
_ERROR_TAIL_LINES: Final = 15
_LOG_TAIL_LINES: Final = 30

INFRA: Final = ("postgres", "rabbitmq", "webhook-mock")
API_SERVICES: Final = (*INFRA, "api")
WORKER: Final = "consumer"
BUILT: Final = ("migrate", "webhook-mock")  # runtime image (api, consumer too) and mock image
IMAGE_REPOSITORIES: Final = ("payments-runtime", "payments-mock")

# Read-only SQL as the test account: the password stays inside the postgres container.
_PSQL: Final = (
    'PGPASSWORD="$(cat /run/secrets/db_test_password)" PGCONNECT_TIMEOUT=5 '
    "PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=10s' "
    "exec psql -X -q -At -v ON_ERROR_STOP=1 -h postgres -U payments_test -d payments -f -"
)
_ADMIN_PSQL: Final = (
    'PGPASSWORD="$(cat /run/secrets/db_admin_password)" PGCONNECT_TIMEOUT=5 '
    "exec psql -X -q -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U payments_admin -d payments -f -"
)


class CommandFailed(Exception):
    """A ``docker`` command failed or timed out. The message holds no secret."""


class StackError(Exception):
    """The stack did not reach the requested state; the message carries the diagnostics."""


def new_project_name(token: str | None = None) -> str:
    """``e2e-`` and 8 random hex characters: unique per run, never a real project's name."""
    name = f"e2e-{token if token is not None else secrets.token_hex(4)}"
    check_project_name(name)
    return name


def check_project_name(name: str) -> str:
    """Refuse anything but an E2E project, so a bug cannot aim ``down -v`` at real data."""
    if _PROJECT_RE.fullmatch(name) is None:
        raise ValueError(f"not an E2E project name: {name!r}")
    return name


def _tail(text: str, lines: int = _ERROR_TAIL_LINES) -> str:
    return "\n".join(text.strip().splitlines()[-lines:])


def run_docker(
    argv: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    stdin: str | None = None,
    timeout: float = COMMAND_TIMEOUT_SECONDS,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    """Run a ``docker`` command from the repository root and capture its output."""
    command = ["docker", *argv]
    try:
        result = subprocess.run(
            command,
            cwd=ROOT,
            env={**os.environ, **(env or {})},
            input=stdin,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise CommandFailed(f"{_describe(command)}: no result within {timeout:g} s") from None
    if check and result.returncode != 0:
        raise CommandFailed(
            f"{_describe(command)}: exit code {result.returncode}\n{_tail(result.stderr)}"
        )
    return result


def _describe(command: Sequence[str]) -> str:
    """The command without its stdin and without arguments of ``sh -c`` scripts."""
    return " ".join("<script>" if "\n" in arg or len(arg) > 120 else arg for arg in command)


# --- parsing docker output ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ServiceState:
    service: str
    state: str  # running, exited, restarting, ...
    health: str  # healthy, unhealthy, starting or "" without a healthcheck
    exit_code: int


def parse_ps(output: str) -> list[ServiceState]:
    """``docker compose ps --format json``: a JSON array (older Compose) or one object a line."""
    text = output.strip()
    if not text:
        return []
    if text.startswith("["):
        rows: list[Any] = json.loads(text)
    else:
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    return [
        ServiceState(
            service=str(row["Service"]),
            state=str(row.get("State", "")),
            health=str(row.get("Health", "")),
            exit_code=int(row.get("ExitCode", 0)),
        )
        for row in rows
    ]


def network_address(networks: Mapping[str, Any], network: str) -> str:
    """The container's IPv4 address on ``network`` from ``.NetworkSettings.Networks``."""
    settings = networks.get(network)
    address = settings.get("IPAddress") if isinstance(settings, Mapping) else None
    if not isinstance(address, str) or not address:
        raise StackError(f"the container is not attached to {network} (has {sorted(networks)})")
    return address


def parse_queue_depths(output: str) -> dict[str, int]:
    """``rabbitmqctl -q list_queues name messages --no-table-headers``: tab-separated lines."""
    depths: dict[str, int] = {}
    for line in output.splitlines():
        if not line.strip():
            continue
        name, messages = line.rsplit("\t", 1)
        depths[name.strip()] = int(messages)
    return depths


# --- one Compose project --------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Resources:
    """Everything Docker holds for one project, by kind."""

    containers: tuple[str, ...] = ()
    volumes: tuple[str, ...] = ()
    networks: tuple[str, ...] = ()

    @property
    def empty(self) -> bool:
        return not (self.containers or self.volumes or self.networks)


def project_resources(project: str) -> Resources:
    """Containers, volumes and networks labelled with ``project`` (stopped ones included)."""
    label = f"label={PROJECT_LABEL}={project}"

    def names(field: str, *argv: str) -> tuple[str, ...]:
        output = run_docker([*argv, "--filter", label, "--format", f"{{{{.{field}}}}}"]).stdout
        return tuple(sorted(line for line in output.splitlines() if line))

    return Resources(
        containers=names("Names", "ps", "-a"),
        volumes=names("Name", "volume", "ls"),
        networks=names("Name", "network", "ls"),
    )


def volume_created(names: Sequence[str]) -> dict[str, str]:
    """``CreatedAt`` of each volume: a volume removed and created again gets a new one."""
    if not names:
        return {}
    output = run_docker(["volume", "inspect", "--format", "{{.Name}}\t{{.CreatedAt}}", *names])
    return dict(line.split("\t", 1) for line in output.stdout.splitlines() if line)


@dataclass(slots=True)
class Compose:
    """``docker compose -p <project> -f ...`` for one E2E project."""

    project: str
    files: tuple[str, ...] = E2E_FILES
    env: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        check_project_name(self.project)

    def argv(self, *args: str) -> list[str]:
        files = [arg for name in self.files for arg in ("-f", name)]
        return ["compose", "-p", self.project, *files, *args]

    def run(
        self,
        *args: str,
        stdin: str | None = None,
        timeout: float = COMMAND_TIMEOUT_SECONDS,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        return run_docker(self.argv(*args), env=self.env, stdin=stdin, timeout=timeout, check=check)

    def states(self) -> dict[str, ServiceState]:
        output = self.run("ps", "-a", "--format", "json").stdout
        return {state.service: state for state in parse_ps(output)}

    def container(self, service: str) -> str:
        cid = self.run("ps", "-q", service).stdout.strip()
        if not cid:
            raise StackError(f"{service} has no running container in {self.project}")
        return cid

    def diagnostics(self, services: Sequence[str] = ()) -> str:
        """``ps`` of the project and the log tail of each named service, for failure reports.

        Logs of the stack are JSON lines without secrets (spec §7.3).
        """
        parts = [self.run("ps", "-a", check=False).stdout.strip()]
        for service in services:
            logs = self.run(
                "logs", "--no-color", "--tail", str(_LOG_TAIL_LINES), service, check=False
            )
            parts.append(f"--- logs of {service}:\n{_tail(logs.stdout + logs.stderr, 40)}")
        return "\n".join(parts)

    def up(
        self, *services: str, no_deps: bool = False, timeout: int = WAIT_TIMEOUT_SECONDS
    ) -> None:
        """``up -d --wait``: running and healthy (one-shot dependencies completed), or fail."""
        args = ["up", "-d", "--wait", "--wait-timeout", str(timeout)]
        if no_deps:
            args.append("--no-deps")
        try:
            self.run(*args, *services, timeout=timeout + 60)
        except CommandFailed as exc:
            raise StackError(f"{exc}\n{self.diagnostics(services)}") from None

    def down(self, *, volumes: bool) -> None:
        args = ["down", "--remove-orphans", "--timeout", str(STOP_TIMEOUT_SECONDS)]
        self.run(*args, *(["-v"] if volumes else []), timeout=STOP_TIMEOUT_SECONDS * 4)

    def admin_sql(self, script: str) -> str:
        """Run ``script`` as the PostgreSQL administrator inside the container (loopback only)."""
        return self.run("exec", "-T", "postgres", "sh", "-c", _ADMIN_PSQL, stdin=script).stdout


# --- the stack under test ----------------------------------------------------------------------


class Stack:
    """The session's E2E project: service control and read-only views of its state."""

    def __init__(self, compose: Compose) -> None:
        self.compose = compose
        self._api_key: str | None = None
        self._addresses: dict[str, str] = {}

    @property
    def project(self) -> str:
        return self.compose.project

    # control

    def up(self, *services: str, no_deps: bool = False) -> None:
        self.compose.up(*services, no_deps=no_deps)
        self._addresses.clear()

    def stop(self, *services: str) -> None:
        self.compose.run("stop", "--timeout", str(STOP_TIMEOUT_SECONDS), *services)
        self._addresses.clear()

    def start(self, *services: str) -> None:
        """Start stopped services again and wait until they are healthy."""
        self.up(*services, no_deps=True)

    def kill(self, service: str, signal: str = "SIGKILL") -> None:
        self.compose.run("kill", "-s", signal, service)
        self._addresses.clear()

    @contextlib.contextmanager
    def stopped(self, service: str) -> Iterator[None]:
        """Stop ``service`` for the block; it is started and healthy again afterwards."""
        self.stop(service)
        try:
            yield
        finally:
            self.start(service)

    def running_services(self) -> list[str]:
        return sorted(
            name for name, state in self.compose.states().items() if state.state == "running"
        )

    def restart_all(self) -> list[str]:
        """``down`` without ``-v`` and ``up --wait`` of the same services: new containers and
        networks, the same volumes. Returns the services that were started again."""
        services = self.running_services()
        self.compose.down(volumes=False)
        self._addresses.clear()
        self.up(*services)
        return services

    def state(self, service: str) -> ServiceState:
        states = self.compose.states()
        if service not in states:
            raise StackError(f"{service} has no container in {self.project}")
        return states[service]

    # addresses and the API key

    def address(self, service: str, network: str) -> str:
        key = f"{service}/{network}"
        if key not in self._addresses:
            cid = self.compose.container(service)
            output = run_docker(["inspect", "-f", "{{json .NetworkSettings.Networks}}", cid])
            networks = json.loads(output.stdout)
            self._addresses[key] = network_address(networks, f"{self.project}_{network}")
        return self._addresses[key]

    def api_url(self) -> str:
        return f"http://{self.address('api', 'ingress')}:{API_PORT}"

    def mock_url(self) -> str:
        return f"http://{self.address('webhook-mock', 'delivery')}:{MOCK_PORT}"

    def api_key(self) -> str:
        """The API key of the stack, read once from the api container and kept in memory."""
        if self._api_key is None:
            output = self.compose.run("exec", "-T", "api", "cat", "/run/secrets/api_key").stdout
            key = output.rstrip()
            if _HEX64_RE.fullmatch(key) is None:
                raise StackError("the api_key secret is not 64 hex characters")
            self._api_key = key
        return self._api_key

    # read-only views

    def sql(self, query: str) -> list[dict[str, Any]]:
        """Rows of ``query`` as JSON objects, read-only, with the privileges of the worker."""
        script = (
            "SET ROLE payments_worker;\n"
            f"SELECT coalesce(json_agg(row_to_json(r)), '[]'::json) FROM ({query}) r;\n"
        )
        output = self.compose.run("exec", "-T", "postgres", "sh", "-c", _PSQL, stdin=script)
        rows: list[dict[str, Any]] = json.loads(output.stdout)
        return rows

    def scalar(self, query: str) -> Any:
        rows = self.sql(query)
        if len(rows) != 1 or len(rows[0]) != 1:
            raise StackError(f"expected one value, got {len(rows)} rows")
        return next(iter(rows[0].values()))

    def queue_depths(self) -> dict[str, int]:
        """Ready plus unacknowledged messages of every queue in the application vhost."""
        output = self.compose.run(
            "exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "-p", AMQP_VHOST,
            "name", "messages", "--no-table-headers",
        ).stdout  # fmt: skip
        return parse_queue_depths(output)

    def resources(self) -> Resources:
        return project_resources(self.project)


# --- secrets and images -------------------------------------------------------------------------

SECRETS_DIR: Final = ".secrets-test"
_BOOTSTRAP_SUMMARY_RE: Final = re.compile(
    r"bootstrap: (?P<created>\d+) created, (?P<kept>\d+) kept, all distinct"
)
# sha256 of every secret file, computed as the owner (uid 10001) in a container without network:
# the host user cannot read the files, and a digest of 256 random bits reveals nothing.
_FINGERPRINTS: Final = """
import hashlib, json, pathlib
print(json.dumps({p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in sorted(pathlib.Path("/secrets").iterdir()) if p.is_file()}))
"""


@dataclass(frozen=True, slots=True)
class BootstrapResult:
    created: int
    kept: int


def parse_bootstrap(output: str) -> BootstrapResult:
    """The summary line of ``tools/bootstrap.py``; it is printed only when the keys are distinct."""
    for line in reversed(output.splitlines()):
        match = _BOOTSTRAP_SUMMARY_RE.fullmatch(line.strip())
        if match is not None:
            return BootstrapResult(int(match["created"]), int(match["kept"]))
    raise StackError(f"no bootstrap summary in its output:\n{_tail(output)}")


def bootstrap_compose(project: str) -> Compose:
    return Compose(f"{check_project_name(project)}-bootstrap", files=(BOOTSTRAP_FILE,))


def bootstrap_test_secrets(project: str) -> BootstrapResult:
    """``compose.bootstrap.yaml run --build --rm bootstrap-test``: create missing keys in
    ``.secrets-test/``, keep existing ones (spec §8.1). Values are never printed."""
    compose = bootstrap_compose(project)
    result = compose.run("run", "--build", "--rm", "bootstrap-test", timeout=BUILD_TIMEOUT_SECONDS)
    return parse_bootstrap(result.stdout)


def secret_fingerprints(image: str) -> dict[str, str]:
    """``{file name: sha256}`` of ``.secrets-test/`` (OPS-01: bootstrap replaces nothing)."""
    output = run_docker(
        [
            "run", "--rm", "--network", "none", "--read-only", "--user", "10001:10001",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
            "--mount", f"type=bind,source={ROOT / SECRETS_DIR},target=/secrets,readonly",
            image, "python", "-I", "-c", _FINGERPRINTS,
        ]
    ).stdout  # fmt: skip
    fingerprints: dict[str, str] = json.loads(output)
    return fingerprints


def runtime_image(tag: str) -> str:
    return f"{IMAGE_REPOSITORIES[0]}:{tag}"


def remove_images(project: str) -> None:
    """Drop this run's image tags (layers shared with other tags stay) and the bootstrap image
    that ``run --build`` named after the bootstrap project."""
    refs = [f"{repository}:{project}" for repository in IMAGE_REPOSITORIES]
    run_docker(["image", "rm", *refs], check=False)
    bootstrap_compose(project).run("down", "--rmi", "local", "--remove-orphans", check=False)


# --- waiting ------------------------------------------------------------------------------------


def wait_for[T](
    probe: Callable[[], T | None],
    *,
    timeout: float,
    interval: float = 1.0,
    what: str,
    detail: Callable[[], str] | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``probe`` until it returns something other than ``None``; fail after ``timeout``.

    The failure names ``what`` was awaited and, if given, the current ``detail``.
    """
    deadline = clock() + timeout
    while True:
        result = probe()
        if result is not None:
            return result
        remaining = deadline - clock()
        if remaining <= 0:
            suffix = f": {detail()}" if detail is not None else ""
            raise AssertionError(f"no {what} within {timeout:g} s{suffix}")
        sleep(min(interval, remaining))
