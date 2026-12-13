"""Fixtures of the E2E suite (test plan §9.2, plan tasks 7.2 and 7.3).

**Host side** (the default; a Linux Docker Engine is required, see ``tests/e2e/stack.py``)::

    uv run pytest -m e2e tests/e2e

Every scenario runs. The scenarios that start, stop, inspect and remove services (OPS-01,
OPS-03, OPS-04, OPS-05, OPS-06, OPS-08, OPS-10, SEC-10) need Docker and therefore run only here,
"from the CI side" (§8.4). Scenarios marked ``e2e_internet`` (the public-DNS part of SEC-10,
``tests/e2e/test_egress.py``) need the internet and are deselected, never skipped, unless
``E2E_INTERNET=1``.

**In the qa container** (§8.3, ``qa e2e`` against the running stack; ``E2E_API_URL`` is set by
``compose.test.yaml``): only the scenarios that need nothing but the running services (OPS-12,
through the ``target`` fixture) are selected; the Docker-driving ones are deselected and
reported once each, never skipped. ``E2E_INTERNET`` changes nothing there: the internet part of
SEC-10 drives Docker too.

``session``: a fresh project ``e2e-<random>`` (or ``$E2E_PROJECT``) from ``compose.test.yaml``
with ``IMAGE_TAG`` set to the project name. Its name is printed first. Secrets come from
``bootstrap-test`` (``.secrets-test/``, existing keys are kept), the images are built for this
run, then
``up -d --wait`` starts PostgreSQL, RabbitMQ, the webhook mock and the API (which waits for
``migrate``). Teardown always runs ``down -v --remove-orphans``, also on Ctrl-C or SIGTERM,
removes the run's images and fails if anything of the project or of the projects derived from
its name is left. ``worker`` adds the consumer on demand.

``summary``: ``$ARTIFACTS_DIR/e2e-summary.json`` (``artifacts/`` by default), written at the
start (with the project name) and again at the end of the session.
"""

from __future__ import annotations

import os
import signal
import time
from collections.abc import Iterator
from dataclasses import dataclass
from types import FrameType

import pytest

from tests.e2e import stack as e2e
from tests.e2e.summary import Summary, summary_path
from tests.e2e.target import Target

HOST_ONLY_FIXTURES = frozenset({"session", "stack", "worker", "project"})
INTERNET_MARKER = "e2e_internet"
FIRST_MODULE = "test_cold_start.py"  # OPS-01 sees the stack exactly as the cold start left it


def _network_target() -> Target | None:
    return Target.from_env(os.environ)


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        f"{INTERNET_MARKER}: E2E scenario that needs the internet; selected only with"
        f" {e2e.INTERNET_ENV}=1",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    e2e_items = [item for item in items if item.get_closest_marker("e2e") is not None]
    if not e2e_items:
        return
    # Stable sort: the cold start checks first, everything else in file order.
    items.sort(key=lambda item: item.path.name != FIRST_MODULE)
    if not e2e.internet_enabled():
        online = [item for item in items if item.get_closest_marker(INTERNET_MARKER) is not None]
        if online:
            config.hook.pytest_deselected(items=online)
            items[:] = [item for item in items if item not in online]
    if os.environ.get("E2E_API_URL"):
        # From what is still selected: an item deselected above must not be counted twice.
        host_only = [
            item for item in items if HOST_ONLY_FIXTURES & set(getattr(item, "fixturenames", ()))
        ]
        if host_only:
            config.hook.pytest_deselected(items=host_only)
            items[:] = [item for item in items if item not in host_only]


def pytest_report_header(config: pytest.Config) -> list[str]:
    lines = []
    in_qa = bool(os.environ.get("E2E_API_URL"))
    if in_qa:
        lines.append(
            "e2e: against the running stack (E2E_API_URL); Docker-driving scenarios deselected"
        )
    if not e2e.internet_enabled():
        # In the qa container the internet scenarios drive Docker too: the variable changes nothing.
        hint = "" if in_qa else f" (set {e2e.INTERNET_ENV}=1)"
        lines.append(f"e2e: {INTERNET_MARKER} scenarios deselected{hint}")
    return lines


@dataclass(frozen=True, slots=True)
class ColdStart:
    """What the session saw while bringing the stack up (OPS-01)."""

    bootstrap: e2e.BootstrapResult
    fingerprints: dict[str, str]
    payments_at_start: int
    seconds: float


@dataclass(frozen=True, slots=True)
class Session:
    stack: e2e.Stack
    cold_start: ColdStart


@pytest.fixture(scope="session")
def project(request: pytest.FixtureRequest) -> str:
    name = os.environ.get("E2E_PROJECT") or e2e.new_project_name()
    e2e.check_project_name(name)
    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    if reporter is not None:
        reporter.write_line(f"e2e: compose project {name}")
    return name


@pytest.fixture(scope="session")
def summary() -> Iterator[Summary]:
    report = Summary(summary_path(), project="")
    report.data["mode"] = "qa" if os.environ.get("E2E_API_URL") else "host"
    yield report
    report.write()


def _interrupt(signum: int, frame: FrameType | None) -> None:
    raise KeyboardInterrupt  # pytest then tears the session down, `down -v` included


@pytest.fixture(scope="session")
def session(project: str, summary: Summary) -> Iterator[Session]:
    summary.data["project"] = project
    summary.write()  # the project name is on disk before anything can hang
    previous = signal.signal(signal.SIGTERM, _interrupt)
    compose = e2e.Compose(project, env=e2e.images(project))
    started = time.monotonic()
    try:
        bootstrap = e2e.bootstrap_test_secrets(project)
        compose.run("config", "--quiet")
        compose.run("build", *e2e.BUILT, timeout=e2e.BUILD_TIMEOUT_SECONDS)
        fingerprints = e2e.secret_fingerprints(e2e.runtime_image(project))
        stack = e2e.Stack(compose)
        stack.up(*e2e.API_SERVICES)
        stack.target()  # reads the secrets while every service that holds one is running
        cold_start = ColdStart(
            bootstrap=bootstrap,
            fingerprints=fingerprints,
            payments_at_start=int(stack.scalar("SELECT count(*) AS n FROM payments")),
            seconds=round(time.monotonic() - started, 1),
        )
        summary.record("cold_start", {"case": "OPS-01", "seconds": cold_start.seconds})
        yield Session(stack, cold_start)
    finally:
        # A second SIGTERM must not cut the cleanup short.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        try:
            _teardown(compose)
        finally:
            signal.signal(signal.SIGTERM, previous)


def _restarts(compose: e2e.Compose) -> dict[str, int]:
    """Restart counts of the long-running application containers that exist."""
    stack = e2e.Stack(compose)
    states = compose.states()
    return {
        service: stack.process(service).restarts
        for service in ("api", e2e.WORKER)
        if service in states and states[service].state == "running"
    }


def _teardown(compose: e2e.Compose) -> None:
    """``down -v`` and image cleanup always; then fail on restarts or anything left behind."""
    problems: list[str] = []
    try:
        restarts = _restarts(compose)
    except (e2e.CommandFailed, e2e.StackError) as exc:
        problems.append(f"restart counts not readable: {exc}")
    else:
        if any(restarts.values()):
            problems.append(f"processes restarted by Docker during the session: {restarts}")
    try:
        compose.down(volumes=True)
    finally:
        e2e.remove_images(compose.project)
    derived = [f"{compose.project}-{suffix}" for suffix in e2e.DERIVED_PROJECTS]
    left = {
        name: resources
        for name in (compose.project, *derived)
        if not (resources := e2e.project_resources(name)).empty
    }
    if left:
        problems.append(f"down -v left resources: {left}")
    if problems:
        raise e2e.StackError("; ".join(problems))


@pytest.fixture(scope="session")
def stack(session: Session) -> e2e.Stack:
    return session.stack


@pytest.fixture(scope="session")
def worker(stack: e2e.Stack) -> e2e.Stack:
    """The same stack with the consumer started and healthy."""
    try:
        stack.up(e2e.WORKER)
    except e2e.StackError:
        # Stopped, it is no longer `running` and its crash loop is not counted at teardown.
        # A consumer that cannot start would otherwise restart forever next to the others.
        stack.compose.run("stop", e2e.WORKER, check=False)
        raise
    return stack


@pytest.fixture
def target(request: pytest.FixtureRequest) -> Target:
    """The running stack over the network: from ``E2E_API_URL`` in the ``qa`` container, else
    the host-side session with the worker (addresses looked up afresh for each test)."""
    network = _network_target()
    if network is not None:
        return network
    host: e2e.Stack = request.getfixturevalue("worker")
    return host.target()
