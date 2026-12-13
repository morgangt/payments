"""The local stack with open egress: OPS-03 (ports, networks, secrets) and SEC-10 (spec §7.2,
§8.1; plan task 6.3).

A stand-in for the developer's stack: ``compose.yaml`` with the ``demo`` profile, project
``<run>-egress``, the images of this run, throwaway secrets for every secret ``compose.yaml``
declares (``compose.e2e-demo.yaml``; the developer's ``.secrets/`` is never read), the API
published by api-proxy on a free loopback port and ``EGRESS_INTERNAL=false``, as ``.env.example``
describes for real webhook receivers. ``APP_ENV=local``, so the URL policy is ``any_public``.

OPS-03: only api-proxy publishes, on 127.0.0.1 only; only the consumer is on ``egress``, which is
internal unless ``EGRESS_INTERNAL=false`` (Compose cannot attach a network per profile; README,
"Допущения и ограничения", documents the deviation) and does not exist in the test stack; every
other network stays internal and the API has no route out even now. Each service sees exactly
its own secrets.

SEC-10, in two parts:

* always (hermetic, no internet): names pinned in the consumer's hosts file
  (``extra_hosts`` of this stand) to a loopback and a private address, and ``localhost``, are
  refused by the address check after the lookup, as ``destination_forbidden``, without a
  connection;
* ``e2e_internet``, only with ``E2E_INTERNET=1`` (deselected otherwise, never skipped): a public
  name (``example.com``, IANA's documentation domain) is resolved over real DNS, allowed and
  attempted — any HTTP answer will do, the body is a dummy payment signed with a throwaway key —
  and ``localtest.me``, which public DNS resolves to 127.0.0.1, is refused.

Each part records how it ended (``hermetic``, ``internet``: ``passed``, ``failed`` or ``null``
when it did not run) in the ``sec10`` section of the E2E summary.

The internet part also needs DNS that answers containers quickly: the webhook deadline of 5 s
covers the lookup, the connection and the answer together, and the test says so when a lookup
is too slow. A host whose first upstream nameserver does not answer containers (every lookup then
waits out glibc's 5 s timeout) can name working ones for this stand's consumer only, e.g.
``E2E_DNS=192.0.2.53``; the application and the other stacks are not affected.
"""

from __future__ import annotations

import ipaddress
import json
import os
import shutil
import socket
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.e2e import client as api
from tests.e2e import isolation
from tests.e2e import stack as e2e
from tests.e2e.summary import Summary, sec10_part
from tests.e2e.target import read_secret

pytestmark = pytest.mark.e2e

# Names the consumer of this stand resolves from its hosts file: no DNS server, no internet.
PINNED_HOSTS = {
    "sec10-loopback.e2e.test": "127.0.0.1",
    "sec10-private.e2e.test": "10.20.30.40",
}
REFUSED_URLS = {
    "loopback": "http://sec10-loopback.e2e.test:8080/payments-e2e-sec10",
    "private": "http://sec10-private.e2e.test:8080/payments-e2e-sec10",
    "localhost": "http://localhost:8080/payments-e2e-sec10",
}
PUBLIC_URL = "https://example.com/payments-e2e-sec10"
PUBLIC_DNS_LOOPBACK_URL = "http://localtest.me:8080/payments-e2e-sec10"
HTTP_ANSWERS = (None, "http_3xx", "http_4xx", "http_5xx")  # last_webhook_error after an answer
LOOKUP_BUDGET_SECONDS = 2.5  # half the webhook deadline (resolve + connect + answer in 5 s)
DELIVERY_SECONDS = 90.0
NETWORKS = {
    "postgres": {"data"},
    "rabbitmq": {"data"},
    "migrate": {"data"},
    "api": {"data", "ingress"},
    "api-proxy": {"ingress", "edge"},
    "consumer": {"data", "delivery", "egress"},
    "webhook-mock": {"delivery"},
}
DB_ROLE_SECRETS = {"db_migrator_password", "db_api_password", "db_worker_password"}
SECRETS = {
    "postgres": {"db_admin_password", "db_diag_password", *DB_ROLE_SECRETS},
    "rabbitmq": {"amqp_password"},
    "migrate": {"db_migrator_password"},
    "api": {"api_key", "db_api_password"},
    "api-proxy": set(),
    "consumer": {"webhook_key", "db_worker_password", "db_diag_password", "amqp_password"},
    "webhook-mock": {"webhook_key"},
}
ROLES = "migrator payments_admin payments_api payments_diag payments_worker"
# getaddrinfo inside a container as the transport calls it: every address of each name, or
# the error class, and the slowest lookup in seconds.
RESOLVE = """
import json, socket, sys, time
answers, slowest = {}, 0.0
for name in sys.argv[1:]:
    started = time.monotonic()
    try:
        infos = socket.getaddrinfo(name, 443, socket.AF_UNSPEC, socket.SOCK_STREAM,
                                   socket.IPPROTO_TCP)
        answers[name] = sorted({info[4][0] for info in infos})
    except OSError as exc:
        answers[name] = type(exc).__name__
    slowest = max(slowest, time.monotonic() - started)
print(json.dumps({"answers": answers, "seconds": round(slowest, 2)}))
"""
# A TCP connection out of the container: "connected" or the error class.
CONNECT = """
import socket, sys
try:
    socket.create_connection((sys.argv[1], 443), timeout=3).close()
    print("connected")
except OSError as exc:
    print(type(exc).__name__)
"""
PAYMENTS_SQL = """
SELECT coalesce(json_agg(json_build_object(
         'id', id, 'status', status, 'webhook_status', webhook_status,
         'webhook_attempts', webhook_attempts, 'last_webhook_error', last_webhook_error)), '[]')
  FROM app.payments WHERE id IN ({ids});
"""


@dataclass(frozen=True, slots=True)
class LocalStack:
    compose: e2e.Compose
    port: int
    secrets: Path

    def client(self) -> httpx.Client:
        key = read_secret(self.secrets / "api_key")
        return httpx.Client(
            base_url=f"http://{isolation.LOOPBACK}:{self.port}",
            headers={"X-API-Key": key.reveal()},
            timeout=httpx.Timeout(api.REQUEST_SECONDS, connect=api.CONNECT_SECONDS),
            trust_env=False,
            follow_redirects=False,
        )

    def python(self, service: str, script: str, *args: str) -> str:
        cid = self.compose.container(service)
        return e2e.run_docker(["exec", cid, "python", "-I", "-c", script, *args]).stdout.strip()

    def rabbitmqctl(self, *args: str) -> list[str]:
        output = self.compose.run("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", *args).stdout
        return sorted(line for line in output.splitlines() if line.strip())

    def payments(self, ids: list[str]) -> dict[str, dict[str, Any]]:
        output = self.compose.admin_sql(PAYMENTS_SQL.format(ids=api.uuid_list(ids)))
        return {row["id"]: row for row in json.loads(output)}

    def create(self, urls: dict[str, str]) -> dict[str, str]:
        """One dummy payment per webhook URL, through api-proxy: ``{name: payment ID}``."""
        with self.client() as client:
            return {
                name: api.create(
                    client,
                    api.new_key(f"sec10-{name}"),
                    api.body(label="sec10") | {"webhook_url": url},
                )["payment_id"]
                for name, url in urls.items()
            }

    def wait_attempted(self, ids: list[str]) -> dict[str, dict[str, Any]]:
        def probe() -> dict[str, dict[str, Any]] | None:
            rows = self.payments(ids)
            done = len(rows) == len(ids) and all(r["webhook_attempts"] >= 1 for r in rows.values())
            return rows if done else None

        return e2e.wait_for(
            probe,
            timeout=DELIVERY_SECONDS,
            interval=1.0,
            what="a first webhook attempt for every payment",
            detail=lambda: json.dumps(list(self.payments(ids).values())),
        )


def _free_loopback_port() -> int:
    with socket.socket() as probe:
        probe.bind((isolation.LOOPBACK, 0))
        port: int = probe.getsockname()[1]
        return port


@pytest.fixture(scope="module")
def local(
    session: object, project: str, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LocalStack]:
    """The local stack with open egress, up and healthy; removed with its volumes afterwards."""
    directory = tmp_path_factory.mktemp("egress")
    secrets_dir = e2e.throwaway_secrets(directory / "secrets")
    consumer: dict[str, Any] = {
        "extra_hosts": [f"{name}:{address}" for name, address in PINNED_HOSTS.items()]
    }
    if nameservers := e2e.nameservers(os.environ.get("E2E_DNS", "")):
        consumer["dns"] = nameservers
    overlay = e2e.write_overlay(directory / "compose.e2e-egress.yaml", {"consumer": consumer})
    port = _free_loopback_port()
    compose = e2e.Compose(
        f"{project}-egress",
        files=(e2e.LOCAL_FILE, e2e.DEMO_OVERLAY, str(overlay)),
        env={
            **e2e.images(project),
            "E2E_SECRETS_DIR": str(secrets_dir),
            "EGRESS_INTERNAL": "false",
            "API_PORT": str(port),
            "APP_ENV": "local",
        },
        profiles=("demo",),
    )
    try:
        compose.up("api-proxy", "consumer", "webhook-mock")
        yield LocalStack(compose, port, secrets_dir)
    finally:
        try:
            e2e.remove_projects(compose)
        finally:
            shutil.rmtree(secrets_dir)


@pytest.mark.case("OPS-03")
def test_only_the_proxy_publishes_and_only_the_consumer_is_on_egress_internal_by_default(
    local: LocalStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = local.compose.project
    containers = local.compose.inspect()
    assert set(containers) == set(NETWORKS)
    hardening = {s: p for s, c in containers.items() if (p := isolation.hardening_problems(c))}
    assert hardening == {}
    ports = {s: b for s, c in containers.items() if (b := isolation.published_ports(c))}
    assert ports == {"api-proxy": [("8000/tcp", isolation.LOOPBACK, str(local.port))]}
    assert {s: isolation.networks_of(c, project) for s, c in containers.items()} == NETWORKS
    assert {s: isolation.secret_mounts(c) for s, c in containers.items()} == SECRETS
    sources = {
        Path(mount["Source"]).parent
        for container in containers.values()
        for mount in container.get("Mounts") or []
        if str(mount.get("Destination", "")).startswith(isolation.SECRETS_MOUNT)
    }
    assert sources == {local.secrets}  # throwaway files only, never the developer's .secrets/

    networks = {
        n["Name"].removeprefix(f"{project}_"): isolation.internal(n)
        for n in e2e.docker_inspect(e2e.project_resources(project).networks)
    }
    # egress is open here only because EGRESS_INTERNAL=false; edge carries the published port
    assert networks == {
        "data": True,
        "delivery": True,
        "ingress": True,
        "egress": False,
        "edge": False,
    }
    # The API stays without a route out: it is on internal networks only.
    api_lookup = json.loads(local.python("api", RESOLVE, "example.com"))
    assert api_lookup["answers"] == {"example.com": "gaierror"}
    assert local.python("api", CONNECT, "1.1.1.1") != "connected"

    roles = local.compose.admin_sql(
        "SELECT string_agg(rolname, ' ' ORDER BY rolname) FROM pg_roles WHERE rolname !~ '^pg_';"
    )
    assert roles.strip() == ROLES  # the diagnostics role, no test role on the local stack
    assert local.rabbitmqctl("list_vhosts", "--no-table-headers") == ["payments"]
    assert local.rabbitmqctl("list_users", "--no-table-headers") == ["payments\t[]"]
    assert local.rabbitmqctl("list_permissions", "-p", "payments", "--no-table-headers") == [
        "payments\t^payments\\.\t^payments\\.\t^payments\\."
    ]

    # The Compose model in every profile: egress is internal unless EGRESS_INTERNAL=false, only
    # the consumer is on it, and the test stack has no egress network at all.
    monkeypatch.delenv("EGRESS_INTERNAL", raising=False)
    base = {k: v for k, v in local.compose.env.items() if k != "EGRESS_INTERNAL"}
    for value, expected in ((None, True), ("true", True), ("false", False)):
        env = base | ({"EGRESS_INTERNAL": value} if value is not None else {})
        files = (e2e.LOCAL_FILE, e2e.DEMO_OVERLAY)
        model = e2e.Compose(project, files, env, profiles=("*",)).config()
        assert isolation.internal(model["networks"]["egress"]) is expected, value
        assert isolation.services_on(model, "egress") == {"consumer"}
    test_model = e2e.Compose(project, env=e2e.images(project), profiles=("*",)).config()
    assert "egress" not in test_model.get("networks", {})
    assert isolation.services_on(test_model, "egress") == set()


@pytest.mark.case("SEC-10")
def test_any_public_refuses_names_resolving_to_loopback_or_private_addresses(
    local: LocalStack, summary: Summary
) -> None:
    with sec10_part(summary, "hermetic"):
        lookup = json.loads(local.python("consumer", RESOLVE, *PINNED_HOSTS, "localhost"))
        assert {name: lookup["answers"][name] for name in PINNED_HOSTS} == {
            name: [address] for name, address in PINNED_HOSTS.items()
        }
        localhost = lookup["answers"]["localhost"]
        assert localhost and all(ipaddress.ip_address(a).is_loopback for a in localhost), localhost

        ids = local.create(REFUSED_URLS)
        rows = local.wait_attempted(list(ids.values()))

        for name in REFUSED_URLS:
            row = rows[ids[name]]
            assert row["last_webhook_error"] == "destination_forbidden", (name, row)
            assert row["webhook_status"] in ("retry", "dead_letter"), (name, row)


@pytest.mark.e2e_internet
@pytest.mark.case("SEC-10")
def test_any_public_delivers_over_public_dns_and_refuses_public_names_of_loopback(
    local: LocalStack, summary: Summary
) -> None:
    with sec10_part(summary, "internet"):
        lookup = json.loads(local.python("consumer", RESOLVE, "example.com", "localtest.me"))
        answers = lookup["answers"]
        public = answers["example.com"]
        assert isinstance(public, list) and public, (
            f"the consumer cannot resolve example.com over egress ({public}): this part of SEC-10"
            " needs DNS and HTTPS to the internet from the Docker host"
        )
        assert all(ipaddress.ip_address(address).is_global for address in public), public
        loopback = answers["localtest.me"]
        assert isinstance(loopback, list) and loopback, f"localtest.me did not resolve: {loopback}"
        assert all(ipaddress.ip_address(address).is_loopback for address in loopback), loopback
        assert lookup["seconds"] < LOOKUP_BUDGET_SECONDS, (
            f"a DNS lookup in the consumer took {lookup['seconds']} s: the webhook deadline is"
            " 5 s for lookup, connection and answer together, so no delivery over real DNS can"
            " succeed on this Docker host. Usually the first nameserver in a container's"
            " /etc/resolv.conf does not answer; name working ones for this stand with E2E_DNS"
            " (see the module docstring)"
        )

        ids = local.create({"public": PUBLIC_URL, "public_dns_loopback": PUBLIC_DNS_LOOPBACK_URL})
        rows = local.wait_attempted(list(ids.values()))

        public_row = rows[ids["public"]]
        assert public_row["last_webhook_error"] in HTTP_ANSWERS, (
            f"example.com was not reached ({public_row['last_webhook_error']}): the consumer has"
            f" no working route to the internet; row {public_row}"
        )
        row = rows[ids["public_dns_loopback"]]
        assert row["last_webhook_error"] == "destination_forbidden", row
        assert row["webhook_status"] in ("retry", "dead_letter"), row
