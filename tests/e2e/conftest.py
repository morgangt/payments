"""Fixtures of the E2E suite (test plan §9.2, plan tasks 7.2 and 7.3).

Run from the repository root on a Linux Docker host (see ``tests/e2e/stack.py``)::

    uv run pytest -m e2e tests/e2e

``stack`` (session): a fresh project ``e2e-<random>`` from ``compose.test.yaml`` and the E2E
overlay. Secrets come from ``bootstrap-test`` (``.secrets-test/``, existing keys are kept), the
images are built for this run, then ``up -d --wait`` starts PostgreSQL, RabbitMQ, the webhook
mock and the API; the API waits for ``migrate`` to complete. Teardown always runs
``down -v --remove-orphans``, removes the run's images and fails if any container, volume or
network of the project is left.

``worker`` (session, on demand): ``up -d --wait consumer`` on the same stack, for the scenarios
that need payments processed and delivered.

``summary`` (session): ``$ARTIFACTS_DIR/e2e-summary.json``, written at the end of the session.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from dataclasses import dataclass

import pytest

from tests.e2e import stack as e2e
from tests.e2e.summary import Summary, summary_path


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
def project() -> str:
    return e2e.new_project_name()


@pytest.fixture(scope="session")
def summary(project: str) -> Iterator[Summary]:
    report = Summary(summary_path(), project=project)
    yield report
    report.write()


@pytest.fixture(scope="session")
def session(project: str, summary: Summary) -> Iterator[Session]:
    compose = e2e.Compose(project, env={"E2E_IMAGE_TAG": project})
    started = time.monotonic()
    try:
        bootstrap = e2e.bootstrap_test_secrets(project)
        compose.run("config", "--quiet")
        compose.run("build", *e2e.BUILT, timeout=e2e.BUILD_TIMEOUT_SECONDS)
        fingerprints = e2e.secret_fingerprints(e2e.runtime_image(project))
        stack = e2e.Stack(compose)
        stack.up(*e2e.API_SERVICES)
        cold_start = ColdStart(
            bootstrap=bootstrap,
            fingerprints=fingerprints,
            payments_at_start=int(stack.scalar("SELECT count(*) FROM payments")),
            seconds=round(time.monotonic() - started, 1),
        )
        summary.record("cold_start", {"seconds": cold_start.seconds})
        yield Session(stack, cold_start)
    finally:
        _teardown(compose)


def _teardown(compose: e2e.Compose) -> None:
    try:
        compose.down(volumes=True)
    finally:
        e2e.remove_images(compose.project)
    left = e2e.project_resources(compose.project)
    if not left.empty:
        raise e2e.StackError(f"down -v left resources of {compose.project}: {left}")


@pytest.fixture(scope="session")
def stack(session: Session) -> e2e.Stack:
    return session.stack


@pytest.fixture(scope="session")
def worker(stack: e2e.Stack) -> e2e.Stack:
    """The same stack with the consumer started and healthy."""
    try:
        stack.up(e2e.WORKER)
    except e2e.StackError:
        # A consumer that cannot start would restart forever next to the other scenarios.
        stack.compose.run("stop", e2e.WORKER, check=False)
        raise
    return stack
