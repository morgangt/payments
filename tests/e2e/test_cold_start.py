"""OPS-01: cold start of a fresh project (spec §8.1, §8.3, §8.4).

The session fixture is the cold start itself: ``bootstrap-test``, image build, ``up --wait`` on
new volumes. These tests check what it left behind, run ``bootstrap-test`` a second time and
take the first payment through the API.
"""

from __future__ import annotations

import pytest
from alembic.script import ScriptDirectory

from tests.e2e import client as api
from tests.e2e import stack as e2e
from tests.e2e.conftest import Session

pytestmark = pytest.mark.e2e

SECRETS = {
    "api_key",
    "webhook_key",
    "db_admin_password",
    "db_migrator_password",
    "db_api_password",
    "db_worker_password",
    "amqp_password",
    "db_test_password",
    "amqp_test_password",
}


@pytest.mark.case("OPS-01")
def test_second_bootstrap_keeps_every_key(session: Session) -> None:
    cold = session.cold_start
    assert set(cold.fingerprints) == SECRETS
    assert len(set(cold.fingerprints.values())) == len(SECRETS)
    assert cold.bootstrap.created + cold.bootstrap.kept == len(SECRETS)

    again = e2e.bootstrap_test_secrets(session.stack.project)

    assert again == e2e.BootstrapResult(created=0, kept=len(SECRETS))
    assert e2e.secret_fingerprints(e2e.runtime_image(session.stack.project)) == cold.fingerprints


@pytest.mark.case("OPS-01")
def test_cold_start_migrates_an_empty_database_and_serves_the_api(session: Session) -> None:
    stack = session.stack
    assert session.cold_start.payments_at_start == 0
    migrate = stack.state("migrate")
    assert (migrate.state, migrate.exit_code) == ("exited", 0)
    heads = ScriptDirectory(str(e2e.ROOT / "migrations")).get_heads()
    assert len(heads) == 1
    assert stack.sql("SELECT version_num FROM alembic_version") == [{"version_num": heads[0]}]
    for service in e2e.API_SERVICES:
        state = stack.state(service)
        assert (service, state.state, state.health) == (service, "running", "healthy")
    # The management API answers the test account: the load sanity reads the DLQ through it.
    assert isinstance(stack.queue_depths(), dict)

    key = api.new_key("cold-start")
    with api.api_client(stack) as client:
        live = api.check_headers(client.get("/health/live"))
        ready = api.check_headers(client.get("/health/ready"))
        created = api.create(client, key)
        fetched = api.get(client, created["payment_id"])

    assert (live.status_code, live.json()) == (200, {"status": "ok"})
    assert (ready.status_code, ready.json()) == (200, {"status": "ok"})
    assert fetched.status_code == 200
    payment = fetched.json()
    assert payment["payment_id"] == created["payment_id"]
    assert payment["created_at"] == created["created_at"]
    assert payment["status"] in {"pending", *api.FINAL_STATUSES}
    outbox = api.outbox_rows(stack, [created["payment_id"]])
    assert [(row["kind"], row["attempt"]) for row in outbox][:1] == [("payment.process", 1)]


@pytest.mark.case("OPS-01")
def test_cold_start_worker_is_healthy_and_declares_its_queues(worker: e2e.Stack) -> None:
    consumer = worker.state(e2e.WORKER)
    assert (consumer.state, consumer.health) == ("running", "healthy")
    depths = worker.queue_depths()
    assert {"payments.new", "payments.dlq"} <= set(depths)
    assert depths["payments.dlq"] == 0
