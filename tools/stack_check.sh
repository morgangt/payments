#!/bin/bash
# Live security check of the Compose stacks (spec §7.3, §8.1, §8.2; test plan DB-07, OPS-03).
#
#   tools/stack_check.sh                       # build, start, check, tear down; needs Docker only
#   STACK_CHECK_KEEP=1 tools/stack_check.sh    # leave both projects running for inspection
#
# Proves against real containers what tests/unit/test_compose_policy.py and test_stack_files.py
# check statically: PostgreSQL roles and privileges on the migrated tables, the RabbitMQ
# accounts, container hardening, networks and the loopback-only API port.
#
# Works in throw-away projects, never in `payments` or `payments-qa`:
#   $STACK_CHECK_PROJECT (default payments-stackcheck)   compose.test.yaml: PostgreSQL,
#       RabbitMQ, webhook-mock, migrations (upgrade -> downgrade -> upgrade)
#   $STACK_CHECK_PROJECT-local                            compose.yaml: the API port binding,
#       served by a stub in the runtime image
# Secrets come from bootstrap / bootstrap-test (.secrets/, .secrets-test/): existing files are
# kept, values are never printed. Both projects end with `down -v`. Not part of `pytest tests`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

readonly PROJECT="${STACK_CHECK_PROJECT:-payments-stackcheck}"
export API_PORT="${STACK_CHECK_API_PORT:-18000}"
readonly RUNTIME_IMAGE=payments-runtime:qa
readonly APP_USER=10001:10001
TEST=(docker compose -p "$PROJECT" -f compose.test.yaml)
LOCAL=(docker compose -p "$PROJECT-local" -f compose.yaml)
BOOT=(docker compose -p "$PROJECT-bootstrap" -f compose.bootstrap.yaml)

passed=0
failed=0

section() { printf '\n== %s\n' "$1"; }
pass() {
    printf 'PASS  %s\n' "$1"
    passed=$((passed + 1))
}
fail() {
    printf 'FAIL  %s%s\n' "$1" "${2:+  [$2]}"
    failed=$((failed + 1))
}
squash() { tr '\n' ' ' | sed 's/  */ /g; s/ $//' | cut -c1-200; }

# check NAME CMD...: CMD must exit 0.
check() {
    local name="$1" out
    shift
    if out="$("$@" 2>&1)"; then pass "$name"; else fail "$name" "$(squash <<<"$out")"; fi
}

# expect NAME EXPECTED CMD...: CMD must exit 0 and print exactly EXPECTED.
expect() {
    local name="$1" expected="$2" out
    shift 2
    if out="$("$@" 2>&1)" && [[ "$out" == "$expected" ]]; then
        pass "$name"
    else
        fail "$name" "expected '$(squash <<<"$expected")', got '$(squash <<<"$out")'"
    fi
}

# refused NAME PATTERN CMD...: CMD must fail with an error matching PATTERN (grep -E).
refused() {
    local name="$1" pattern="$2" out
    shift 2
    if out="$("$@" 2>&1)"; then
        fail "$name" "unexpectedly allowed"
    elif grep -qE "$pattern" <<<"$out"; then
        pass "$name"
    else
        fail "$name" "failed for another reason: $(squash <<<"$out")"
    fi
}

cleanup() {
    local code=$?
    if [[ "${STACK_CHECK_KEEP:-0}" == 1 ]]; then
        printf '\nSTACK_CHECK_KEEP=1: projects %s and %s-local left running\n' "$PROJECT" "$PROJECT"
        return
    fi
    docker rm -f "$PROJECT-api-stub" >/dev/null 2>&1 || true
    "${LOCAL[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
    "${TEST[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
    exit "$code"
}
trap cleanup EXIT

# --- psql inside the postgres container; the password is read there from /run/secrets ---------

# psql_as ROLE SECRET HOST DATABASE SQL
psql_as() {
    "${TEST[@]}" exec -T postgres sh -c '
        PGPASSWORD="$(cat "/run/secrets/$2")" PGCONNECT_TIMEOUT=5 \
            exec psql -X -q -At -v ON_ERROR_STOP=1 -h "$3" -U "$1" -d "$4" -c "$5"' \
        sh "$@"
}
admin() { psql_as payments_admin db_admin_password 127.0.0.1 payments "$1"; }
api() { psql_as payments_api db_api_password postgres payments "$1"; }
worker() { psql_as payments_worker db_worker_password postgres payments "$1"; }
migrator() { psql_as migrator db_migrator_password postgres payments "$1"; }
tester() { psql_as payments_test db_test_password postgres "${2:-payments}" "$1"; }

readonly DENIED='permission denied|must be owner'
readonly PAYMENT_ID=0193b8a0-0000-7000-8000-00000000c001
readonly MESSAGE_ID=0193b8a0-0000-7000-8000-00000000c002
readonly REQUEST_ID=0193b8a0-0000-7000-8000-00000000c003
readonly T1="
INSERT INTO payments (id, idempotency_key, request_hash, amount, currency, webhook_url, status,
    simulate_decline, process_attempts, created_at, updated_at, webhook_status, webhook_attempts)
VALUES ('$PAYMENT_ID', 'stack-check-1', decode(repeat('ab', 32), 'hex'), 10.00, 'RUB',
    'http://webhook-mock:8080/hooks/payments', 'pending', false, 0, now(), now(), 'not_ready', 0);
INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
    available_at, publish_attempts, publish_after)
VALUES ('$MESSAGE_ID', '$PAYMENT_ID', 'payment.process', 1,
    jsonb_build_object('message_id', '$MESSAGE_ID', 'payment_id', '$PAYMENT_ID',
                       'kind', 'payment.process', 'attempt', 1),
    '$REQUEST_ID', now(), now(), 0, now());"

# --- AMQP probes from a hardened one-off container on the data network ---------------------

readonly AMQP_PROBE='
import asyncio
from pathlib import Path

import aio_pika

PASSWORD = Path("/run/secrets/amqp_password").read_text().rstrip()


async def connect(user: str, password: str, vhost: str) -> aio_pika.abc.AbstractConnection:
    return await aio_pika.connect(
        host="rabbitmq", login=user, password=password, virtualhost=vhost, timeout=5
    )


async def refused(name: str, user: str, password: str, vhost: str) -> None:
    try:
        connection = await connect(user, password, vhost)
    except Exception as exc:  # noqa: BLE001 - any refusal is fine, the type is reported
        print(f"ok {name} ({type(exc).__name__})")
    else:
        await connection.close()
        print(f"bad {name} (connected)")


async def main() -> None:
    await refused("guest-default-vhost-refused", "guest", "guest", "/")
    await refused("guest-payments-vhost-refused", "guest", "guest", "payments")
    await refused("app-user-wrong-password-refused", "payments", "0" * 64, "payments")
    await refused("app-user-other-vhost-refused", "payments", PASSWORD, "/")
    connection = await connect("payments", PASSWORD, "payments")
    print("ok app-user-login-to-payments-vhost")
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("payments.stackcheck", durable=True)
        await queue.delete()
        print("ok app-user-declares-in-payments-namespace")
        channel = await connection.channel()
        try:
            await channel.declare_queue("stackcheck.outside", durable=True)
        except Exception as exc:  # noqa: BLE001
            print(f"ok app-user-outside-namespace-refused ({type(exc).__name__})")
        else:
            print("bad app-user-outside-namespace-refused (declared)")


asyncio.run(main())
'

amqp_probe() {
    docker run --rm --network "${PROJECT}_data" --user "$APP_USER" --read-only \
        --cap-drop ALL --security-opt no-new-privileges:true --memory 128m --pids-limit 64 \
        --mount "type=bind,source=$PWD/.secrets-test/amqp_password,target=/run/secrets/amqp_password,readonly" \
        "$RUNTIME_IMAGE" python -c "$AMQP_PROBE"
}

# --- container hardening ------------------------------------------------------------------------

hardening() {
    local label="$1" cid="$2" config process mounts memory pids
    config="$(docker inspect -f '{{.Config.User}}|{{.HostConfig.ReadonlyRootfs}}|{{.HostConfig.CapDrop}}|{{.HostConfig.CapAdd}}|{{.HostConfig.SecurityOpt}}|{{.HostConfig.Privileged}}|{{.HostConfig.NetworkMode}}' "$cid")"
    if [[ "$config" == "$APP_USER|true|[ALL]|[]|[no-new-privileges:true]|false|"* && "$config" != *"|host" ]]; then
        pass "$label: user $APP_USER, read-only root, cap_drop ALL, no-new-privileges, not privileged"
    else
        fail "$label: hardening" "$config"
    fi
    read -r memory pids < <(docker inspect -f '{{.HostConfig.Memory}} {{or .HostConfig.PidsLimit 0}}' "$cid")
    if ((memory > 0 && pids > 0)); then
        pass "$label: memory limit $((memory / 1048576))m, pids limit $pids"
    else
        fail "$label: memory and pids limits" "memory=$memory pids=$pids"
    fi
    process="$(docker exec "$cid" sh -c 'id -u; while read -r key value _; do [ "$key" = Uid: ] && echo "$value"; done < /proc/1/status; if touch /stack-check-probe 2>/dev/null; then echo writable; else echo read-only; fi' 2>&1 | squash)"
    if [[ "$process" == "10001 10001 read-only" ]]; then
        pass "$label: processes run as uid 10001 (PID 1 too), root filesystem not writable"
    else
        fail "$label: processes" "$process"
    fi
    mounts="$(docker inspect -f '{{range .Mounts}}{{.Source}} {{end}}' "$cid")"
    if [[ "$mounts" == *docker.sock* ]]; then fail "$label: Docker socket mounted"; else pass "$label: no Docker socket"; fi
}

networks_of() { docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' "$1" | squash; }
internal_flags() { docker network inspect -f '{{.Internal}}' "$@" | squash; }
# http_status_line PORT: first line of GET / on 127.0.0.1:PORT, with bash's /dev/tcp (no curl).
http_status_line() (
    exec 3<>"/dev/tcp/127.0.0.1/$1"
    printf 'GET / HTTP/1.0\r\n\r\n' >&3
    head -n 1 <&3 | tr -d '\r'
)

# ================================================================================================

section "Compose files"
version="$(docker compose version --short)"
if printf '%s\n%s\n' 2.24.0 "${version#v}" | sort -V -C; then
    pass "Docker Compose $version >= 2.24"
else
    fail "Docker Compose $version >= 2.24"
fi
check "config: compose.yaml" docker compose -f compose.yaml config --quiet
check "config: compose.yaml --profile demo" docker compose -f compose.yaml --profile demo config --quiet
check "config: compose.yaml + compose.dev.yaml --profile demo" \
    docker compose -f compose.yaml -f compose.dev.yaml --profile demo config --quiet
check "config: compose.test.yaml" docker compose -f compose.test.yaml config --quiet
check "config: compose.bootstrap.yaml" docker compose -f compose.bootstrap.yaml config --quiet

section "Build: runtime, mock, qa, bootstrap"
check "build compose.test.yaml (runtime, mock, qa)" "${TEST[@]}" build
check "build compose.yaml --profile demo --profile qa" "${LOCAL[@]}" --profile demo --profile qa build
check "build compose.bootstrap.yaml (bootstrap)" "${BOOT[@]}" build

# policy KIND COMPOSE-ARGS...: tools/compose_policy.py on the resolved model, in a container
# (the host needs no Python).
policy() {
    local kind="$1"
    shift
    docker compose "$@" config --format json |
        docker run -i --rm --network none --read-only --user "$APP_USER" \
            -v "$PWD/tools/compose_policy.py:/opt/policy/compose_policy.py:ro" \
            "$RUNTIME_IMAGE" python -I /opt/policy/compose_policy.py "$kind"
}
check "policy: resolved compose.yaml (all profiles)" \
    policy local -f compose.yaml --profile demo --profile qa
check "policy: resolved compose.test.yaml" policy test -f compose.test.yaml
check "policy: resolved compose.bootstrap.yaml" policy bootstrap -f compose.bootstrap.yaml

expect "runtime image: user app, no uv/pip/compiler, no test dependencies, bytecode compiled" \
    "10001 none none 1" \
    docker run --rm --network none --read-only "$RUNTIME_IMAGE" sh -c '
        tools=$(for t in uv pip pip3 gcc cc make; do command -v "$t"; done)
        python -c "import pytest" 2>/dev/null && dev=present || dev=none
        pyc=$(find /app/src/payments -name "settings.*.pyc" | wc -l)
        echo "$(id -u) ${tools:-none} $dev $pyc"'

section "Secrets (bootstrap twice: nothing is replaced)"
check "bootstrap-test creates or keeps .secrets-test/" "${BOOT[@]}" run --rm bootstrap-test
bootstrap_summary() { "${BOOT[@]}" run --rm bootstrap-test 2>/dev/null | tail -n 1; }
expect "bootstrap-test again: 0 created, 9 kept" "bootstrap: 0 created, 9 kept, all distinct" \
    bootstrap_summary
check "bootstrap creates or keeps .secrets/ (for the local stack)" "${BOOT[@]}" run --rm bootstrap
secret_files() { stat -c '%a %u %s' .secrets-test/* | grep -c '^600 10001 64$'; }
expect "secret files: mode 600, owner 10001, 64 bytes" "9" secret_files

section "Start: postgres, rabbitmq, webhook-mock (up --wait), migrations (run --rm)"
# Fresh volumes, so the init scripts run with the files of this checkout.
"${TEST[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${LOCAL[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
check "up -d --wait postgres rabbitmq webhook-mock" \
    "${TEST[@]}" up -d --wait --wait-timeout 180 postgres rabbitmq webhook-mock
check "migrate: alembic upgrade head" "${TEST[@]}" run --rm --no-deps migrate
check "migrate: alembic downgrade base" \
    "${TEST[@]}" run --rm --no-deps migrate alembic -c migrations/alembic.ini downgrade base
check "migrate: alembic upgrade head again" "${TEST[@]}" run --rm --no-deps migrate
expect "alembic_version holds the single head" "0001" admin "SELECT version_num FROM app.alembic_version"

section "PostgreSQL: roles"
expect "only payments_admin is a superuser; app roles cannot create roles, replicate or bypass RLS; only payments_test creates databases" \
    "$(printf '%s\n' 'migrator|f|f|f|f|f' 'payments_admin|t|t|t|t|t' 'payments_api|f|f|f|f|f' 'payments_test|f|t|f|f|f' 'payments_worker|f|f|f|f|f')" \
    admin "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls FROM pg_roles WHERE rolname !~ '^pg_' ORDER BY 1"
expect "no postgres/guest-style default role" "0" admin "SELECT count(*) FROM pg_roles WHERE rolname IN ('postgres', 'guest', 'admin')"
expect "passwords are stored as SCRAM-SHA-256" "t" \
    admin "SELECT bool_and(rolpassword LIKE 'SCRAM-SHA-256\$%') FROM pg_authid WHERE rolcanlogin"
expect "api session settings: 5s statement, 3s lock, 15s idle-in-transaction, UTC, search_path app" \
    "5s|3s|15s|UTC|app" api "SELECT current_setting('statement_timeout'), current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout'), current_setting('TimeZone'), current_setting('search_path')"
expect "worker session settings: 10s statement, 5s lock, 15s idle-in-transaction, UTC, search_path app" \
    "10s|5s|15s|UTC|app" worker "SELECT current_setting('statement_timeout'), current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout'), current_setting('TimeZone'), current_setting('search_path')"
refused "api: wrong password rejected" 'password authentication failed' \
    "${TEST[@]}" exec -T postgres sh -c 'PGPASSWORD=wrong psql -X -h postgres -U payments_api -d payments -c "SELECT 1"'
refused "admin: no access over the network (pg_hba)" 'pg_hba.conf rejects connection|no pg_hba.conf entry' \
    psql_as payments_admin db_admin_password postgres payments "SELECT 1"
refused "api: no CONNECT on the maintenance database" 'permission denied for database' \
    psql_as payments_api db_api_password postgres postgres "SELECT 1"

section "PostgreSQL: privileges on the migrated tables (DB-07)"
expect "privilege matrix: api SELECT/INSERT, worker SELECT/INSERT/UPDATE, alembic_version SELECT only" \
    "$(printf '%s\n' 'payments_api|alembic_version|SELECT' 'payments_api|outbox|INSERT,SELECT' 'payments_api|payments|INSERT,SELECT' 'payments_worker|alembic_version|SELECT' 'payments_worker|outbox|INSERT,SELECT,UPDATE' 'payments_worker|payments|INSERT,SELECT,UPDATE')" \
    admin "SELECT r, t, string_agg(p, ',' ORDER BY p) FROM (VALUES ('payments_api'), ('payments_worker'), ('payments_test')) rr(r) CROSS JOIN (VALUES ('payments'), ('outbox'), ('alembic_version')) tt(t) CROSS JOIN (VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('DELETE'), ('TRUNCATE'), ('REFERENCES'), ('TRIGGER')) pp(p) WHERE has_table_privilege(r, 'app.' || t, p) GROUP BY 1, 2 ORDER BY 1, 2"
check "api: T1 inserts payments and outbox" api "$T1"
expect "api: reads payments, outbox and alembic_version" "1|1|0001" \
    api "SELECT (SELECT count(*) FROM payments), (SELECT count(*) FROM outbox), (SELECT version_num FROM alembic_version)"
refused "api: cannot UPDATE payments after T1" "$DENIED" api "UPDATE payments SET updated_at = now()"
refused "api: cannot UPDATE outbox" "$DENIED" api "UPDATE outbox SET published_at = now()"
refused "api: cannot DELETE payments" "$DENIED" api "DELETE FROM payments"
refused "api: cannot DELETE outbox" "$DENIED" api "DELETE FROM outbox"
refused "api: cannot TRUNCATE" "$DENIED" api "TRUNCATE outbox"
check "worker: UPDATE payments and outbox" \
    worker "UPDATE payments SET updated_at = now() WHERE id = '$PAYMENT_ID'; UPDATE outbox SET publish_attempts = publish_attempts WHERE id = '$MESSAGE_ID'"
expect "worker: reads alembic_version" "0001" worker "SELECT version_num FROM alembic_version"
refused "worker: cannot DELETE payments" "$DENIED" worker "DELETE FROM payments"
refused "worker: cannot DELETE outbox" "$DENIED" worker "DELETE FROM outbox WHERE id = '$MESSAGE_ID'"
refused "worker: cannot TRUNCATE" "$DENIED" worker "TRUNCATE payments CASCADE"
for role in api worker; do
    refused "$role: cannot write alembic_version" "$DENIED" $role "UPDATE alembic_version SET version_num = version_num"
    refused "$role: cannot INSERT into alembic_version" "$DENIED" $role "INSERT INTO alembic_version VALUES ('x')"
    refused "$role: no DDL in schema app" "$DENIED" $role "CREATE TABLE app.stack_check (i int)"
    refused "$role: no objects in schema public" "$DENIED" $role "CREATE TABLE public.stack_check (i int)"
    refused "$role: no temporary tables" "$DENIED" $role "CREATE TEMP TABLE stack_check (i int)"
    refused "$role: cannot ALTER application tables" "$DENIED" $role "ALTER TABLE payments ADD COLUMN stack_check int"
    refused "$role: cannot DROP application tables" "$DENIED" $role "DROP TABLE outbox"
    refused "$role: cannot create schemas" "$DENIED" $role "CREATE SCHEMA stack_check"
done
refused "migrator: no objects in schema public" "$DENIED" migrator "CREATE TABLE public.stack_check (i int)"
check "migrator: DDL in schema app (rolled back)" \
    migrator "BEGIN; CREATE TABLE app.stack_check (i int); DROP TABLE app.stack_check; ROLLBACK"
refused "payments_test: no table privileges of its own" "$DENIED" tester "SELECT count(*) FROM app.payments"
expect "payments_test: SET ROLE payments_api works (for integration tests)" "1" \
    tester "SET ROLE payments_api; SELECT count(*) FROM payments"
check "payments_test: creates an isolated database and applies init-db.sql there" \
    "${TEST[@]}" exec -T postgres sh -c '
        export PGPASSWORD="$(cat /run/secrets/db_test_password)"
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "DROP DATABASE IF EXISTS stack_check_db" -c "CREATE DATABASE stack_check_db" &&
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d stack_check_db -f /etc/postgresql/init-db.sql &&
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "DROP DATABASE stack_check_db"'

section "RabbitMQ: accounts"
rabbit_users() { "${TEST[@]}" exec -T rabbitmq rabbitmqctl -q list_users --no-table-headers | sort; }
expect "users: payments (no tags), payments_test (administrator, test stack only); no guest" \
    "$(printf 'payments\t[]\npayments_test\t[administrator]')" \
    rabbit_users
expect "vhosts: payments only (no default /)" "payments" \
    "${TEST[@]}" exec -T rabbitmq rabbitmqctl -q list_vhosts --no-table-headers
expect "payments: permissions in vhost payments only, limited to payments.*" \
    "$(printf 'payments\t^payments\\.\t^payments\\.\t^payments\\.')" \
    "${TEST[@]}" exec -T rabbitmq rabbitmqctl -q list_user_permissions payments --no-table-headers
amqp_out="$(amqp_probe 2>&1)" || true
for probe in guest-default-vhost-refused guest-payments-vhost-refused \
    app-user-wrong-password-refused app-user-other-vhost-refused \
    app-user-login-to-payments-vhost app-user-declares-in-payments-namespace \
    app-user-outside-namespace-refused; do
    line="$(grep -E "^(ok|bad) $probe( |$)" <<<"$amqp_out" || true)"
    if [[ "$line" == "ok "* ]]; then pass "amqp: $probe"; else fail "amqp: $probe" "${line:-$(tail -n 2 <<<"$amqp_out" | squash)}"; fi
done
expect "rendered definitions: tmpfs file 0600, no plaintext password" "600 10001 0" \
    "${TEST[@]}" exec -T rabbitmq sh -c 'printf "%s %s " "$(stat -c %a /run/rabbitmq-init/definitions.json)" "$(stat -c %u /run/rabbitmq-init/definitions.json)"; grep -c -F -f /run/secrets/amqp_password /run/rabbitmq-init/definitions.json || true'

section "Containers: hardening and networks (OPS-03)"
for service in postgres rabbitmq webhook-mock; do
    hardening "$service" "$("${TEST[@]}" ps -q "$service")"
    expect "$service: no published ports" "" docker port "$("${TEST[@]}" ps -q "$service")"
done
expect "postgres: only on the data network" "${PROJECT}_data" networks_of "$("${TEST[@]}" ps -q postgres)"
expect "rabbitmq: only on the data network" "${PROJECT}_data" networks_of "$("${TEST[@]}" ps -q rabbitmq)"
expect "webhook-mock: only on the delivery network" "${PROJECT}_delivery" networks_of "$("${TEST[@]}" ps -q webhook-mock)"
expect "data and delivery networks are internal" "true true" \
    internal_flags "${PROJECT}_data" "${PROJECT}_delivery"
expect "test stack: no egress network" "" docker network ls -q --filter "name=^${PROJECT}_egress\$"

section "API port of the local stack: 127.0.0.1 only"
check "start the api service with a stub server (--service-ports)" \
    "${LOCAL[@]}" run -d --service-ports --no-deps --name "$PROJECT-api-stub" api \
    python -m http.server 8000 --bind 0.0.0.0
sleep 2
expect "published as 127.0.0.1:$API_PORT only" "8000/tcp -> 127.0.0.1:$API_PORT" docker port "$PROJECT-api-stub"
expect "reachable on loopback" "HTTP/1.0 200 OK" http_status_line "$API_PORT"
hardening "api (runtime image)" "$PROJECT-api-stub"
expect "api: on data and ingress networks" "${PROJECT}-local_data ${PROJECT}-local_ingress" networks_of "$PROJECT-api-stub"
expect "local data network is internal, ingress is not (it publishes the port)" "true false" \
    internal_flags "${PROJECT}-local_data" "${PROJECT}-local_ingress"

printf '\n%d passed, %d failed\n' "$passed" "$failed"
[[ "$failed" == 0 ]]
