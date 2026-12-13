"""Compose control for the E2E suite (spec §8.3, §8.4; test plan §9.2 level E2E, plan task 7.2).

**Where it runs.** The scenarios that start, stop, kill, inspect and remove services (OPS-01,
OPS-03, OPS-04, OPS-05, OPS-06, OPS-08, OPS-10, SEC-10) run on the host that owns Docker — "from
the CI side" of §8.4 — never inside the ``qa`` container, whose scripts do not manage Docker
(§8.3). The load sanity
scenario (OPS-12) only needs the running services and also runs in ``qa e2e``
(``tests/e2e/target.py``).

Every host-side run gets a unique project ``e2e-<8 hex>`` (or ``$E2E_PROJECT``, validated the
same way) with ``compose.test.yaml`` and ``IMAGE_TAG`` set to the project name, so the images
built for the run are tagged for it alone and another build on the machine cannot replace the
code under test; resources are found by the ``com.docker.compose.project`` label, so nothing of
another project is ever touched.

How the host reaches the services, without publishing any port of the test stack:

* HTTP, SQL and the RabbitMQ management API go straight to the container addresses on the
  project's networks (``ingress`` for the API, ``delivery`` for the mock, ``data`` for the
  database and the broker). Docker Engine on Linux routes them from the host, internal networks
  included; Docker Desktop does not, so the host side needs a Linux Docker Engine (CI is one);
* the secrets are owned by uid 10001 and unreadable for the host user: the API key and the test
  account passwords are read once from the containers that hold them, kept in memory as
  :class:`~tests.e2e.target.Secret` and never printed;
* the database is read as ``payments_test`` with ``SET ROLE payments_worker`` in a read-only
  session, queue depths come from the management API, deliveries from the mock's read-only
  ``/internal`` routes.

Failures name the command, its exit code and the tail of its error output; secrets never reach
a command line, an environment variable of ``docker`` or a message.
"""

from __future__ import annotations

import contextlib
import ipaddress
import json
import os
import re
import secrets
import socket
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

import asyncpg
import httpx
from tools import bootstrap

from tests.e2e.target import Secret, Target, secret_from_text

ROOT: Final = Path(__file__).resolve().parents[2]
TEST_FILE: Final = "compose.test.yaml"
LOCAL_FILE: Final = "compose.yaml"
BOOTSTRAP_FILE: Final = "compose.bootstrap.yaml"
DEMO_OVERLAY: Final = "tests/e2e/compose.e2e-demo.yaml"  # compose.yaml, throwaway secrets
E2E_FILES: Final = (TEST_FILE,)

PROJECT_LABEL: Final = "com.docker.compose.project"
# The suffix limit matches what qa accepts in the E2E summary (payments.tools.run_report).
_PROJECT_RE: Final = re.compile(r"e2e-[0-9a-f]{8}(-[a-z]{1,16})?")

API_PORT: Final = 8000
MOCK_PORT: Final = 8080
DB_PORT: Final = 5432
AMQP_API_PORT: Final = 15672
UNAVAILABLE_HOST: Final = "unavailable.invalid"  # RFC 6761: never resolves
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
# Projects a session derives from its name: secrets, OPS-10's demo and temporary one, the
# local stack with open egress of OPS-03/SEC-10 and OPS-08's stand with a broken migration.
DERIVED_PROJECTS: Final = ("bootstrap", "demo", "tmp", "egress", "broken")
# The secrets of compose.yaml, as bootstrap creates them; a stand-in for the local stack gets
# throwaway ones for every one of them (a unit test ties the list to compose.yaml).
LOCAL_SECRETS: Final[tuple[str, ...]] = bootstrap.LOCAL_SECRETS
INTERNET_ENV: Final = "E2E_INTERNET"  # "1" selects the scenarios marked e2e_internet

_ADMIN_PSQL: Final = (
    'PGPASSWORD="$(cat /run/secrets/db_admin_password)" PGCONNECT_TIMEOUT=5 '
    "exec psql -X -q -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U payments_admin -d payments -f -"
)


class CommandFailed(Exception):
    """A ``docker`` command failed or timed out. The message holds no secret."""


class StackError(Exception):
    """The stack did not reach the requested state; the message carries the diagnostics."""


def images(tag: str) -> dict[str, str]:
    """Environment of a project that uses the images built for the run tagged ``tag``."""
    return {"IMAGE_TAG": tag}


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


_PROCESS_FORMAT: Final = "{{.Id}} {{.RestartCount}} {{.State.StartedAt}} {{.State.Pid}}"


@dataclass(frozen=True, slots=True)
class ProcessInfo:
    container: str
    restarts: int
    started_at: str
    pid: int


def parse_process(output: str) -> ProcessInfo:
    """``docker inspect -f '{{.Id}} {{.RestartCount}} {{.State.StartedAt}} {{.State.Pid}}'``."""
    container, restarts, started_at, pid = output.split()
    return ProcessInfo(container, int(restarts), started_at, int(pid))


def docker_inspect(names: Sequence[str]) -> list[dict[str, Any]]:
    """``docker inspect`` of containers or networks (they share the command)."""
    data: list[dict[str, Any]] = json.loads(run_docker(["inspect", *names]).stdout)
    return data


def containers_by_service(containers: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Inspected containers keyed by their Compose service label (one container a service)."""
    by_service: dict[str, dict[str, Any]] = {}
    for container in containers:
        service = container["Config"]["Labels"]["com.docker.compose.service"]
        if service in by_service:
            raise StackError(f"{service} has more than one container")
        by_service[service] = dict(container)
    return by_service


def throwaway_secrets(directory: Path, names: Sequence[str] = LOCAL_SECRETS) -> Path:
    """64 hex characters per file, like bootstrap, for a stand-in of the local stack. The
    directory stays private to the host user (0700); the files are world-readable so that uid
    10001 can read its bind-mounted copy. The caller removes the directory."""
    directory.mkdir(mode=0o700)
    for name in names:
        path = directory / name
        path.write_text(secrets.token_hex(32), encoding="ascii")
        path.chmod(0o644)
    return directory


def internet_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Whether the scenarios that need the internet (marker ``e2e_internet``) are selected."""
    return (os.environ if env is None else env).get(INTERNET_ENV) == "1"


def nameservers(value: str) -> list[str]:
    """Comma-separated IP addresses (``E2E_DNS``); anything else is refused."""
    if not value.strip():
        return []
    return [str(ipaddress.ip_address(item.strip())) for item in value.split(",")]


def write_overlay(path: Path, services: Mapping[str, Mapping[str, Any]]) -> Path:
    """A Compose overlay of a test stand (JSON is YAML), generated by the test, never committed."""
    path.write_text(json.dumps({"services": services}), encoding="utf-8")
    return path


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


def remove_projects(*composes: Compose) -> None:
    """``down -v`` every project, then fail if anything of one of them is left."""
    errors: list[str] = []
    for compose in composes:
        try:
            compose.down(volumes=True)
        except CommandFailed as exc:
            errors.append(str(exc))
        left = project_resources(compose.project)
        if not left.empty:
            errors.append(f"{compose.project}: {left}")
    if errors:
        raise StackError("\n".join(errors))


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
    profiles: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        check_project_name(self.project)

    def argv(self, *args: str) -> list[str]:
        files = [arg for name in self.files for arg in ("-f", name)]
        profiles = [arg for name in self.profiles for arg in ("--profile", name)]
        return ["compose", "-p", self.project, *files, *profiles, *args]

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

    def config(self) -> dict[str, Any]:
        """The resolved model (``config --format json``) with this project's env and profiles."""
        model: dict[str, Any] = json.loads(self.run("config", "--format", "json").stdout)
        return model

    def inspect(self) -> dict[str, dict[str, Any]]:
        """``docker inspect`` of every container of the project, stopped ones too, by service."""
        ids = self.run("ps", "-a", "-q").stdout.split()
        return containers_by_service(docker_inspect(ids)) if ids else {}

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
        self._secrets: dict[str, Secret] = {}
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

    def process(self, service: str) -> ProcessInfo:
        """Identity of the service's process: a restart by Docker keeps the container ID but
        changes the start time and the restart count."""
        output = run_docker(["inspect", "-f", _PROCESS_FORMAT, self.compose.container(service)])
        return parse_process(output.stdout)

    def assert_never_restarted(self, *services: str) -> None:
        """Containers are fresh per session: any restart by Docker means a process died."""
        restarts = {service: self.process(service).restarts for service in services}
        assert restarts == dict.fromkeys(services, 0), f"restarted by Docker: {restarts}"

    # addresses, secrets and the network view

    def address(self, service: str, network: str) -> str:
        key = f"{service}/{network}"
        if key not in self._addresses:
            cid = self.compose.container(service)
            output = run_docker(["inspect", "-f", "{{json .NetworkSettings.Networks}}", cid])
            networks = json.loads(output.stdout)
            self._addresses[key] = network_address(networks, f"{self.project}_{network}")
        return self._addresses[key]

    def secret(self, service: str, name: str) -> Secret:
        """A secret read once from a container that mounts it, kept in memory only."""
        if name not in self._secrets:
            output = self.compose.run("exec", "-T", service, "cat", f"/run/secrets/{name}")
            try:
                self._secrets[name] = secret_from_text(output.stdout)
            except ValueError:
                raise StackError(f"the {name} secret is not 64 hex characters") from None
        return self._secrets[name]

    def _host(self, service: str, network: str) -> str:
        """The address, or a name that never resolves while the service is stopped: a scenario
        may read the database during a broker outage, and the other way round."""
        try:
            return self.address(service, network)
        except StackError:
            return UNAVAILABLE_HOST

    def target(self) -> Target:
        """The stack seen over the network, as from the ``qa`` container; addresses are looked
        up again after containers were recreated. The secrets must have been read once while
        their services ran (the session does that right after the start)."""
        return Target(
            api=f"http://{self._host('api', 'ingress')}:{API_PORT}",
            mock=f"http://{self._host('webhook-mock', 'delivery')}:{MOCK_PORT}",
            db_host=self._host("postgres", "data"),
            db_port=DB_PORT,
            amqp_api=f"http://{self._host('rabbitmq', 'data')}:{AMQP_API_PORT}",
            key=self.api_key(),
            db_password=self.secret("postgres", "db_test_password"),
            amqp_password=self.secret("rabbitmq", "amqp_test_password"),
        )

    def api_url(self) -> str:
        return f"http://{self.address('api', 'ingress')}:{API_PORT}"

    def mock_url(self) -> str:
        return f"http://{self.address('webhook-mock', 'delivery')}:{MOCK_PORT}"

    def api_key(self) -> Secret:
        return self.secret("api", "api_key")

    # read-only views over the network

    def sql(self, query: str) -> list[dict[str, Any]]:
        return self.target().sql(query)

    def scalar(self, query: str) -> Any:
        return self.target().scalar(query)

    def queue_depths(self) -> dict[str, int]:
        return self.target().queue_depths()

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


# Host directories bootstrap-test mounts and may hand to uid 10001 (compose.bootstrap.yaml).
BOOTSTRAP_TEST_MOUNTS: Final = (SECRETS_DIR, "artifacts")


def refuse_symlinked_mounts(root: Path) -> None:
    """Refuse a symlinked ``.secrets-test`` or ``artifacts`` under ``root``, as README does.

    Docker would mount the link's target, and inside the container the link no longer shows:
    bootstrap-test could hand a directory elsewhere on the host to uid 10001. The entrypoint's
    check of the mount source is the second line of defence, this one comes first.
    """
    linked = [name for name in BOOTSTRAP_TEST_MOUNTS if (root / name).is_symlink()]
    if linked:
        raise StackError(f"{' and '.join(linked)}: a symbolic link, bootstrap-test not run")


def bootstrap_test_secrets(project: str) -> BootstrapResult:
    """``compose.bootstrap.yaml run --build --rm bootstrap-test``: create missing keys in
    ``.secrets-test/``, keep existing ones (spec §8.1). Values are never printed. Refused
    before anything runs when ``.secrets-test`` or ``artifacts`` is a symbolic link."""
    refuse_symlinked_mounts(ROOT)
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


# Errors of a probe that only mean "not yet": a service restarting, a connection refused, a
# docker command racing a container start. Anything else (a bad query, a failed assertion) fails
# at once.
TRANSIENT: Final[tuple[type[BaseException], ...]] = (
    httpx.TransportError,
    CommandFailed,
    ConnectionError,
    socket.gaierror,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
)


def wait_for[T](
    probe: Callable[[], T | None],
    *,
    timeout: float,
    interval: float = 1.0,
    what: str,
    detail: Callable[[], str] | None = None,
    transient: tuple[type[BaseException], ...] = TRANSIENT,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``probe`` until it returns something other than ``None``; fail after ``timeout``.

    A ``transient`` error counts as "not yet". The failure names ``what`` was awaited, the last
    transient error (its type only) and, if given, the current ``detail``.
    """
    deadline = clock() + timeout
    last_error = ""
    while True:
        try:
            result = probe()
        except transient as exc:
            result, last_error = None, type(exc).__name__
        else:
            last_error = ""
        if result is not None:
            return result
        remaining = deadline - clock()
        if remaining <= 0:
            parts = [f"no {what} within {timeout:g} s"]
            if last_error:
                parts.append(f"last error {last_error}")
            if detail is not None:
                try:
                    parts.append(detail())
                except transient as exc:
                    parts.append(f"no detail ({type(exc).__name__})")
            raise AssertionError(": ".join(parts))
        sleep(min(interval, remaining))
