"""OPS-03 on the test stack: roles, volume permissions, secrets, ports and networks (spec §7.3,
§8.1, §8.3).

Asserted on the session's running containers, the consumer included, not on the Compose files
(``tests/unit/test_compose_policy.py`` checks those statically):

* every container runs as 10001:10001 with a read-only root, no capabilities, no new
  privileges, no Docker socket and no host namespaces, and every process in it has uid 10001;
* nothing publishes a port, every network is internal and there is no ``egress`` network;
* each service is on its own networks only and sees exactly its own secrets, files of mode
  0600 owned by uid 10001; the data directories belong to uid 10001 and are closed to others;
* the PostgreSQL roles are exactly the expected ones with pinned attributes and hold only
  their grants (no DDL for the application roles, no ``public`` schema); the broker has exactly
  the application and the test account, one vhost and one set of permissions.

The local stack (api-proxy on loopback, ``egress`` for the consumer) is checked in
``test_egress.py``.
"""

from __future__ import annotations

import pytest

from tests.e2e import isolation
from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

NETWORKS = {
    "postgres": {"data"},
    "rabbitmq": {"data"},
    "migrate": {"data"},
    "api": {"data", "ingress"},
    "consumer": {"data", "delivery"},
    "webhook-mock": {"delivery"},
}
DB_SECRETS = {"db_migrator_password", "db_api_password", "db_worker_password"}
SECRETS = {
    "postgres": {"db_admin_password", "db_test_password", *DB_SECRETS},
    "rabbitmq": {"amqp_password", "amqp_test_password"},
    "migrate": {"db_migrator_password"},
    "api": {"api_key", "db_api_password"},
    "consumer": {"webhook_key", "db_worker_password", "amqp_password"},
    "webhook-mock": {"webhook_key"},
}
# The directories each service writes its state to. The root of the RabbitMQ volume is the
# image's /var/lib/rabbitmq (mode 1777, uid 999) that a fresh volume inherits; the node's data
# lives below it.
DATA_DIRS = {
    "postgres": "/var/lib/postgresql/data/pgdata",
    "rabbitmq": "/var/lib/rabbitmq/mnesia",
    "webhook-mock": "/data",
}
ROLE_FLAGS = ("superuser", "createrole", "bypassrls", "replication")
TABLE_PRIVILEGES = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")
PRIVILEGES_SQL = """
SELECT r.rolname AS role,
       r.rolsuper AS superuser, r.rolcreaterole AS createrole,
       r.rolbypassrls AS bypassrls, r.rolreplication AS replication,
       has_schema_privilege(r.rolname, 'public', 'CREATE') AS public_create,
       has_schema_privilege(r.rolname, 'app', 'CREATE') AS app_create,
       has_database_privilege(r.rolname, current_database(), 'TEMP') AS temp,
       {tables}
  FROM pg_roles r
 WHERE r.rolname IN ('migrator', 'payments_api', 'payments_worker')
 ORDER BY r.rolname
""".format(
    tables=",\n       ".join(
        f"ARRAY(SELECT p FROM unnest(ARRAY{list(TABLE_PRIVILEGES)}) WITH ORDINALITY AS t(p, n)"  # noqa: S608 - constants only
        f" WHERE has_table_privilege(r.rolname, 'app.{table}', p) ORDER BY n) AS {table}"
        for table in ("payments", "outbox", "alembic_version")
    )
)
EVERY = list(TABLE_PRIVILEGES)
ATTRIBUTES_SQL = """
SELECT rolname AS role, rolsuper AS superuser, rolcreatedb AS createdb,
       rolcreaterole AS createrole, rolcanlogin AS login, rolreplication AS replication,
       rolbypassrls AS bypassrls
  FROM pg_roles WHERE rolname !~ '^pg_' ORDER BY rolname
"""
RUNTIME = {
    "superuser": False,
    "createdb": False,
    "createrole": False,
    "login": True,
    "replication": False,
    "bypassrls": False,
}
# Every role that is not built in, with its attributes: the bootstrap superuser of the image,
# the three application roles and the test stack's own test role (no diagnostics role here).
ROLE_ATTRIBUTES = {
    "payments_admin": dict.fromkeys(RUNTIME, True),
    "migrator": RUNTIME,
    "payments_api": RUNTIME,
    "payments_worker": RUNTIME,
    "payments_test": RUNTIME | {"createdb": True},
}


def _exec(container: str, script: str) -> str:
    return e2e.run_docker(["exec", container, "sh", "-c", script]).stdout


@pytest.mark.case("OPS-03")
def test_containers_are_hardened_isolated_and_see_only_their_secrets(worker: e2e.Stack) -> None:
    containers = worker.compose.inspect()
    assert set(containers) == set(NETWORKS)
    running = {s for s, c in containers.items() if c["State"]["Running"]}
    assert running == set(NETWORKS) - {"migrate"}

    hardening = {s: p for s, c in containers.items() if (p := isolation.hardening_problems(c))}
    assert hardening == {}
    ports = {s: b for s, c in containers.items() if (b := isolation.published_ports(c))}
    assert ports == {}
    assert {s: isolation.networks_of(c, worker.project) for s, c in containers.items()} == NETWORKS
    assert {s: isolation.secret_mounts(c) for s, c in containers.items()} == SECRETS

    networks = e2e.docker_inspect(worker.resources().networks)
    assert {n["Name"].removeprefix(f"{worker.project}_") for n in networks} == {
        "data",
        "delivery",
        "ingress",
    }  # no egress network at all
    assert all(isolation.internal(network) for network in networks)

    for service in sorted(running):
        cid = containers[service]["Id"]
        top = e2e.run_docker(["top", cid, "-o", "pid,uid"]).stdout
        assert isolation.parse_uids(top) == {isolation.APP_UID}, service
        files = isolation.parse_stat(_exec(cid, "stat -c '%n %a %u' /run/secrets/*"))
        assert files == {
            f"{isolation.SECRETS_MOUNT}{name}": ("600", isolation.APP_UID)
            for name in SECRETS[service]
        }, service
    for service, path in DATA_DIRS.items():
        cid = containers[service]["Id"]
        ((mode, uid),) = isolation.parse_stat(_exec(cid, f"stat -c '%n %a %u' {path}")).values()
        assert uid == isolation.APP_UID, service
        assert int(mode, 8) & 0o007 == 0, f"{service}: {path} is open to others ({mode})"


@pytest.mark.case("OPS-03")
def test_database_and_broker_accounts_hold_only_their_grants(stack: e2e.Stack) -> None:
    attributes = {row.pop("role"): row for row in stack.sql(ATTRIBUTES_SQL)}
    assert attributes == ROLE_ATTRIBUTES
    roles = {row.pop("role"): row for row in stack.sql(PRIVILEGES_SQL)}
    assert set(roles) == {"migrator", "payments_api", "payments_worker"}
    for role, row in roles.items():
        assert [flag for flag in ROLE_FLAGS if row[flag]] == [], role
        assert row["public_create"] is False, role
        assert row["temp"] is False, role
    assert roles["migrator"]["app_create"] is True
    assert roles["migrator"]["payments"] == EVERY  # the owner of the tables
    assert {role: roles[role]["app_create"] for role in ("payments_api", "payments_worker")} == {
        "payments_api": False,
        "payments_worker": False,
    }
    expected = {
        "payments_api": ["SELECT", "INSERT"],
        "payments_worker": ["SELECT", "INSERT", "UPDATE"],
    }
    for role, granted in expected.items():
        assert roles[role]["payments"] == granted, role
        assert roles[role]["outbox"] == granted, role
        assert roles[role]["alembic_version"] == ["SELECT"], role

    target = stack.target()
    users = {user["name"]: user["tags"] for user in target.management("users")}
    assert users == {"payments": [], "payments_test": ["administrator"]}  # no guest
    permissions = {
        (p["user"], p["vhost"]): (p["configure"], p["write"], p["read"])
        for p in target.management("permissions")
    }  # every user: payments_test acts through the management API only
    assert permissions == {("payments", "payments"): ("^payments\\.",) * 3}
    assert {vhost["name"] for vhost in target.management("vhosts")} == {"payments"}
