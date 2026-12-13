#!/bin/bash
# Live security check of the Compose stacks (spec §7.3, §8.1, §8.2; test plan DB-07, OPS-03).
#
#   tools/stack_check.sh                       # build, start, check, tear down; needs Docker only
#   STACK_CHECK_KEEP=1 tools/stack_check.sh    # leave both projects running for inspection
#
# Proves against real containers what tests/unit/test_compose_policy.py and test_stack_files.py
# check statically: PostgreSQL roles and privileges on the migrated tables, the RabbitMQ
# accounts, container hardening, networks, the loopback-only API port and that nothing but the
# consumer (and only with EGRESS_INTERNAL=false) has a route out of Docker.
#
# Works in throw-away projects, never in `payments` or `payments-qa`:
#   $STACK_CHECK_PROJECT (default payments-stackcheck)   compose.test.yaml: PostgreSQL,
#       RabbitMQ, webhook-mock, migrations (upgrade -> downgrade -> upgrade)
#   $STACK_CHECK_PROJECT-local                            compose.yaml: `up --wait api-proxy`
#       (PostgreSQL, migrate, the API, api-proxy on 127.0.0.1:$STACK_CHECK_API_PORT)
#   $STACK_CHECK_PROJECT-egress                           compose.yaml, EGRESS_INTERNAL=false
# Images are tagged $STACK_CHECK_IMAGE_TAG (default stackcheck-<pid>) and removed at the end,
# so parallel runs and the stacks of the checkout never share a tag. The egress probe connects
# to $STACK_CHECK_EGRESS_TARGET (default 1.1.1.1:443); the open-egress case needs the internet.
# Secrets come from bootstrap / bootstrap-test (.secrets/, .secrets-test/): existing files are
# kept, values are never printed. Every project ends with `down -v`. Not part of `pytest tests`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

readonly PROJECT="${STACK_CHECK_PROJECT:-payments-stackcheck}"
export API_PORT="${STACK_CHECK_API_PORT:-18000}"
export IMAGE_TAG="${STACK_CHECK_IMAGE_TAG:-stackcheck-$$}"
readonly RUNTIME_IMAGE="payments-runtime:$IMAGE_TAG"
readonly APP_USER=10001:10001
readonly EGRESS_TARGET="${STACK_CHECK_EGRESS_TARGET:-1.1.1.1:443}"
TEST=(docker compose -p "$PROJECT" -f compose.test.yaml)
LOCAL=(docker compose -p "$PROJECT-local" -f compose.yaml)
EGRESS=(env EGRESS_INTERNAL=false docker compose -p "$PROJECT-egress" -f compose.yaml)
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
note() { printf 'NOTE  %s\n' "$*"; }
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
        printf '\nSTACK_CHECK_KEEP=1: projects %s, %s-local and %s-egress and images :%s left\n' \
            "$PROJECT" "$PROJECT" "$PROJECT" "$IMAGE_TAG"
        return
    fi
    "${EGRESS[@]}" --profile demo --profile qa down -v --remove-orphans --rmi local >/dev/null 2>&1 || true
    "${LOCAL[@]}" --profile demo --profile qa down -v --remove-orphans --rmi local >/dev/null 2>&1 || true
    "${TEST[@]}" down -v --remove-orphans --rmi local >/dev/null 2>&1 || true
    "${BOOT[@]}" down --remove-orphans --rmi local >/dev/null 2>&1 || true
    docker image rm "payments-runtime:$IMAGE_TAG" "payments-mock:$IMAGE_TAG" \
        "payments-qa:$IMAGE_TAG" >/dev/null 2>&1 || true
    exit "$code"
}
trap cleanup EXIT

# bootstrap_run SERVICE: `run --rm SERVICE` of compose.bootstrap.yaml, the only way this script
# runs it, once the host directories it may mount are known not to be symbolic links: inside the
# container a link is already its target, which the entrypoint would hand to uid 10001.
bootstrap_run() {
    local dir
    for dir in .secrets .secrets-test artifacts; do
        if test -L "$dir"; then
            printf '%s is a symbolic link: %s not run\n' "$dir" "$1" >&2
            return 1
        fi
    done
    "${BOOT[@]}" run --rm "$1"
}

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
# Every row of pg_db_role_setting as role|database|settings ('*' for all). Role settings are
# defaults a role may change on itself (ALTER ROLE ... SET); this pins them from outside. The
# settings of a row are sorted (byte order), so the same ones applied in another order match.
readonly ROLE_SETTINGS_SQL="SELECT coalesce(r.rolname, '*'), coalesce(d.datname, '*'), array_to_string(ARRAY(SELECT c FROM unnest(s.setconfig) c ORDER BY c COLLATE \"C\"), ',') FROM pg_db_role_setting s LEFT JOIN pg_roles r ON r.oid = s.setrole LEFT JOIN pg_database d ON d.oid = s.setdatabase ORDER BY 1, 2"
# Every membership in a role outside pg_*, as role|member|admin|inherit|set, one per line. The
# member is not filtered: payments_test may hand payments_it to a predefined role as well.
readonly MEMBERSHIPS_SQL="SELECT format('%s|%s|%s|%s|%s', r.rolname, m.rolname, a.admin_option, a.inherit_option, a.set_option) FROM pg_auth_members a JOIN pg_roles r ON r.oid = a.roleid JOIN pg_roles m ON m.oid = a.member WHERE r.rolname !~ '^pg_' ORDER BY r.rolname, m.rolname"
# Roles other than a superuser that may run a large-object function, one per line: every lo_*,
# loread and lowrite in any schema except the read-only ones of pg_catalog, not the names
# init-db.sh revokes, so a writer added by a later PostgreSQL shows up here until init-db.sh
# revokes it too, and so does a function of another schema that only borrows a reader's name.
readonly LO_WRITERS_SQL="SELECT r.rolname || ' ' || p.oid::regprocedure FROM pg_roles r CROSS JOIN pg_proc p WHERE NOT r.rolsuper AND r.rolname !~ '^pg_' AND p.proname ~ '^lo(_|read\$|write\$)' AND NOT (p.pronamespace = 'pg_catalog'::regnamespace AND p.proname IN ('lo_close', 'lo_get', 'lo_lseek', 'lo_lseek64', 'lo_tell', 'lo_tell64', 'loread')) AND has_function_privilege(r.oid, p.oid, 'EXECUTE') ORDER BY 1"
# Every attribute of every role outside pg_*, one per line: name|login|no password|superuser|
# inherit|createrole|createdb|replication|bypassrls|connection limit|valid until. A role holding
# ADMIN OPTION on another (payments_test on payments_it) may ALTER most of them, or rename it.
readonly ROLES_SQL="SELECT rolname, rolcanlogin, rolpassword IS NULL, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls, rolconnlimit, coalesce(rolvaliduntil::text, 'none') FROM pg_authid WHERE rolname !~ '^pg_' ORDER BY 1"
# The roles of tools/init-db.sh as ROLES_SQL prints them: the test stack (DB_TEST_ROLE=true)
# and the local stack (DB_DIAG_ROLE=true).
readonly TEST_ROLES='migrator|t|f|f|t|f|f|f|f|-1|none
payments_admin|t|f|t|t|t|t|t|t|-1|none
payments_api|t|f|f|t|f|f|f|f|-1|none
payments_it|f|t|f|t|f|f|f|f|-1|none
payments_test|t|f|f|t|t|t|f|f|-1|none
payments_worker|t|f|f|t|f|f|f|f|-1|none'
readonly LOCAL_ROLES='migrator|t|f|f|t|f|f|f|f|-1|none
payments_admin|t|f|t|t|t|t|t|t|-1|none
payments_api|t|f|f|t|f|f|f|f|-1|none
payments_diag|t|f|f|t|f|f|f|f|3|none
payments_worker|t|f|f|t|f|f|f|f|-1|none'
# sh script for the postgres container: payments_test makes the administrator a member of
# payments_it, and pg_hba.conf must still refuse the administrator from the data network. The
# membership is taken back on any exit of the script, an interruption included (it exits
# 130 on INT, 143 on TERM, 129 on HUP, as the shell would); a failed REVOKE fails the probe,
# otherwise its exit code is that of the grep.
readonly ADMIN_IN_GROUP_PROBE='
    export PGPASSWORD="$(cat /run/secrets/db_test_password)"
    as_tester() { psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "$1"; }
    undo() { as_tester "REVOKE payments_it FROM payments_admin" || exit 1; }
    trap undo EXIT
    trap "exit 130" INT
    trap "exit 143" TERM
    trap "exit 129" HUP
    as_tester "GRANT payments_it TO payments_admin" || exit 1
    PGPASSWORD="$(cat /run/secrets/db_admin_password)" psql -X -q -h postgres -U payments_admin -d postgres -c "SELECT 1" 2>&1 | grep -q "pg_hba.conf rejects connection"'
# The settings tools/init-db.sh gives each role (sorted, as ROLE_SETTINGS_SQL prints them).
readonly MIGRATOR_SETTINGS='TimeZone=UTC,search_path=app'
readonly API_SETTINGS='TimeZone=UTC,idle_in_transaction_session_timeout=15s,lock_timeout=3s,search_path=app,statement_timeout=5s'
readonly WORKER_SETTINGS='TimeZone=UTC,idle_in_transaction_session_timeout=15s,lock_timeout=5s,search_path=app,statement_timeout=10s'
readonly TEST_SETTINGS='TimeZone=UTC,createrole_self_grant=set, inherit,search_path=app'
readonly DIAG_SETTINGS='TimeZone=UTC,default_transaction_read_only=on,idle_in_transaction_session_timeout=30s,lock_timeout=5s,search_path=app,statement_timeout=5s,temp_file_limit=256MB'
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

# --- egress: a TCP connect to $EGRESS_TARGET and a DNS lookup of a public name ----------------

readonly EGRESS_PROBE='
import errno
import socket
import sys

host, port = sys.argv[1], int(sys.argv[2])
try:
    socket.create_connection((host, port), timeout=5).close()
    tcp = "connected"
except OSError as exc:
    tcp = "unreachable" if exc.errno == errno.ENETUNREACH else f"error:{exc}"
try:
    socket.getaddrinfo("example.com", 443)
    dns = "resolves"
except OSError:
    dns = "no-dns"
print(tcp, dns)
'
# The same in bash, for the postgres and rabbitmq images.
readonly EGRESS_PROBE_SH='
if err="$( (exec 3<>"/dev/tcp/$0/$1") 2>&1)"; then tcp=connected
elif [[ "$err" == *"Network is unreachable"* ]]; then tcp=unreachable
else tcp="error:$err"; fi
if getent ahosts example.com >/dev/null 2>&1; then dns=resolves; else dns=no-dns; fi
echo "$tcp $dns"'
readonly NO_ROUTE="unreachable no-dns"

# egress_run COMPOSE-ARRAY-NAME SERVICE: the probe in a one-off container of SERVICE (same image,
# user, networks and hardening; dependencies are not started).
egress_run() {
    local -n compose="$1"
    "${compose[@]}" run --rm --no-deps -T --entrypoint python "$2" \
        -c "$EGRESS_PROBE" "${EGRESS_TARGET%:*}" "${EGRESS_TARGET##*:}" 2>/dev/null
}
egress_exec_py() { docker exec "$1" python -c "$EGRESS_PROBE" "${EGRESS_TARGET%:*}" "${EGRESS_TARGET##*:}"; }
egress_exec_sh() { docker exec "$1" bash -c "$EGRESS_PROBE_SH" "${EGRESS_TARGET%:*}" "${EGRESS_TARGET##*:}"; }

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
# http_status_line PORT PATH: first line of GET PATH on 127.0.0.1:PORT, with bash's /dev/tcp.
http_status_line() (
    exec 3<>"/dev/tcp/127.0.0.1/$1"
    printf 'GET %s HTTP/1.0\r\nHost: localhost\r\n\r\n' "$2" >&3
    head -n 1 <&3 | tr -d '\r'
)
# wait_http PORT PATH: until something answers HTTP there, at most 30 s.
wait_http() {
    local _
    for _ in $(seq 30); do
        [[ "$(http_status_line "$1" "$2" 2>/dev/null)" == HTTP/* ]] && return 0
        sleep 1
    done
    return 1
}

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

# policy KIND COMPOSE-ARGS...: tools/compose_policy.py on the resolved model with every profile,
# in a container (the host needs no Python).
policy() {
    local kind="$1"
    shift
    docker compose "$@" --profile '*' config --format json |
        docker run -i --rm --network none --read-only --user "$APP_USER" \
            -v "$PWD/tools/compose_policy.py:/opt/policy/compose_policy.py:ro" \
            "$RUNTIME_IMAGE" python -I /opt/policy/compose_policy.py "$kind" "$PWD"
}
check "policy: resolved compose.yaml (--profile '*')" policy local -f compose.yaml
check "policy: resolved compose.test.yaml (--profile '*')" policy test -f compose.test.yaml
check "policy: resolved compose.yaml + compose.dev.yaml, dev rules (--profile '*')" \
    policy dev -f compose.yaml -f compose.dev.yaml
check "policy: resolved compose.bootstrap.yaml (--profile '*')" policy bootstrap -f compose.bootstrap.yaml
expect "qa image: the spec and the test plan are in the build context, the other docs are not" "spec-and-plan" \
    docker run --rm --network none --read-only --entrypoint sh "payments-qa:$IMAGE_TAG" -c '
        ls /app/docs | tr "\n" " " | grep -qx "payments-spec-v1.2.md payments-test-plan-v1.2.md " && echo spec-and-plan'

expect "runtime image: user app, no uv/pip/compiler, no test dependencies, bytecode compiled" \
    "10001 none none 1" \
    docker run --rm --network none --read-only "$RUNTIME_IMAGE" sh -c '
        tools=$(for t in uv pip pip3 gcc cc make; do command -v "$t"; done)
        python -c "import pytest" 2>/dev/null && dev=present || dev=none
        pyc=$(find /app/src/payments -name "settings.*.pyc" | wc -l)
        echo "$(id -u) ${tools:-none} $dev $pyc"'

section "Secrets (bootstrap twice: nothing is replaced)"
# A committed symlink .secrets, .secrets-test or artifacts would send bootstrap's bind mount
# elsewhere in every clone (.gitignore ignores the names, `git add -f` does not care).
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    expect "git: nothing named .secrets, .secrets-test or artifacts is tracked" "" \
        git ls-files -- .secrets .secrets-test artifacts
else
    note "not a git checkout: tracked .secrets, .secrets-test or artifacts not checked"
fi
check "bootstrap-test creates or keeps .secrets-test/" bootstrap_run bootstrap-test
bootstrap_summary() { bootstrap_run bootstrap-test 2>/dev/null | tail -n 1; }
expect "bootstrap-test again: 0 created, 9 kept" "bootstrap: 0 created, 9 kept, all distinct" \
    bootstrap_summary
check "bootstrap creates or keeps .secrets/ (for the local stack)" bootstrap_run bootstrap
secret_files() { stat -c '%a %u %s' .secrets-test/* | grep -c '^600 10001 64$'; }
expect "secret files: mode 600, owner 10001, 64 bytes" "9" secret_files

section "Start: postgres, rabbitmq, webhook-mock (up --wait), migrations (run --rm)"
# Fresh volumes, so the init scripts run with the files of this checkout.
"${TEST[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${LOCAL[@]}" --profile demo --profile qa down -v --remove-orphans >/dev/null 2>&1 || true
"${EGRESS[@]}" --profile demo --profile qa down -v --remove-orphans >/dev/null 2>&1 || true
check "up -d --wait postgres rabbitmq webhook-mock" \
    "${TEST[@]}" up -d --wait --wait-timeout 180 postgres rabbitmq webhook-mock
check "migrate: alembic upgrade head" "${TEST[@]}" run --rm --no-deps migrate
check "migrate: alembic downgrade base" \
    "${TEST[@]}" run --rm --no-deps migrate alembic -c migrations/alembic.ini downgrade base
check "migrate: alembic upgrade head again" "${TEST[@]}" run --rm --no-deps migrate
expect "alembic_version holds the single head" "0001" admin "SELECT version_num FROM app.alembic_version"

section "PostgreSQL: roles"
# Every attribute, not only the elevated ones: payments_test holds ADMIN OPTION on payments_it,
# so it could make the group a login role with a password, give it CREATEDB or CREATEROLE
# (which every login of the integration suites could then SET ROLE to), lift its connection
# limit, drop INHERIT, set VALID UNTIL or rename it.
expect "roles: every attribute as init-db.sh creates them; only payments_admin is a superuser, only payments_test creates databases and roles, payments_it is a NOLOGIN group without a password" \
    "$TEST_ROLES" admin "$ROLES_SQL"
expect "no postgres/guest-style default role" "0" admin "SELECT count(*) FROM pg_roles WHERE rolname IN ('postgres', 'guest', 'admin')"
expect "passwords are stored as SCRAM-SHA-256" "t" \
    admin "SELECT bool_and(rolpassword LIKE 'SCRAM-SHA-256\$%') FROM pg_authid WHERE rolcanlogin"
expect "role settings: exactly those of init-db.sh, none per database or for a whole database" \
    "$(printf '%s\n' "migrator|*|$MIGRATOR_SETTINGS" "payments_api|*|$API_SETTINGS" \
        "payments_test|*|$TEST_SETTINGS" "payments_worker|*|$WORKER_SETTINGS")" \
    admin "$ROLE_SETTINGS_SQL"
expect "large objects: only the administrator may create or write them (payments)" "" \
    admin "$LO_WRITERS_SQL"
expect "large objects: the same in template1, so in every database created later" "" \
    psql_as payments_admin db_admin_password 127.0.0.1 template1 "$LO_WRITERS_SQL"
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
refused "payments_test: cannot alter the stack's roles" "$DENIED" \
    tester "ALTER ROLE payments_api NOLOGIN" postgres
refused "payments_test: cannot grant itself the stack's roles" "$DENIED" \
    tester "GRANT payments_api TO payments_test WITH INHERIT TRUE" postgres
# pg_hba admits the role (it gets as far as the CONNECT privilege it lacks), then it is dropped.
# The role is dropped on any exit of the probe, as in ADMIN_IN_GROUP_PROBE.
check "payments_test: a login role it creates in payments_it is admitted from the data network" \
    "${TEST[@]}" exec -T postgres sh -c '
        export PGPASSWORD="$(cat /run/secrets/db_test_password)"
        as_tester() { psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "$1"; }
        undo() { as_tester "DROP ROLE IF EXISTS stack_check_it" || exit 1; }
        trap undo EXIT
        trap "exit 130" INT
        trap "exit 143" TERM
        trap "exit 129" HUP
        as_tester "DROP ROLE IF EXISTS stack_check_it" || exit 1
        as_tester "CREATE ROLE stack_check_it LOGIN IN ROLE payments_it PASSWORD '"'"'stack-check'"'"'" || exit 1
        PGPASSWORD=stack-check psql -X -q -h postgres -U stack_check_it -d postgres -c "SELECT 1" 2>&1 | grep -q "permission denied for database"'
check "payments_test: creates an isolated database and applies init-db.sql there" \
    "${TEST[@]}" exec -T postgres sh -c '
        export PGPASSWORD="$(cat /run/secrets/db_test_password)"
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "DROP DATABASE IF EXISTS stack_check_db" -c "CREATE DATABASE stack_check_db" &&
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d stack_check_db -f /etc/postgresql/init-db.sql &&
        psql -X -q -v ON_ERROR_STOP=1 -h postgres -U payments_test -d postgres -c "DROP DATABASE stack_check_db"'

# payments_test administers payments_it, so it can make the administrator a member; pg_hba.conf
# must still reject the administrator from the data network.
check "payments_admin: rejected from the data network, even as a member of payments_it" \
    "${TEST[@]}" exec -T postgres sh -c "$ADMIN_IN_GROUP_PROBE"
# Nothing inside PostgreSQL stops payments_test from handing a role it administers (its own,
# payments_it) to the stack's roles: the exact memberships are pinned from outside.
expect "role memberships: exactly those of init-db.sh, all of them payments_test's" \
    "$(printf '%s\n' 'migrator|payments_test|f|f|t' 'payments_api|payments_test|f|f|t' \
        'payments_it|payments_test|t|f|f' 'payments_worker|payments_test|f|f|t')" \
    admin "$MEMBERSHIPS_SQL"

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

# Listening sockets of epmd (4369) and the Erlang distribution (25672), IPv4 and IPv6.
rabbit_dist_listeners() {
    "${TEST[@]}" exec -T rabbitmq awk \
        '$4 == "0A" && ($2 ~ /:1111$/ || $2 ~ /:6448$/) { print $2 }' \
        /proc/net/tcp /proc/net/tcp6 | sort | squash
}
expect "epmd and the Erlang distribution listen on loopback only (127.0.0.1, epmd also ::1)" \
    "00000000000000000000000001000000:1111 0100007F:1111 0100007F:6448" rabbit_dist_listeners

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

section "Local stack: the API behind api-proxy, 127.0.0.1 only"
note "The consumer is started for the diagnostics checks below; its egress and PID 1 are"
note "probed in one-off containers of its service (same image, user, networks and hardening)."
check "local: up -d --wait api-proxy (postgres healthy -> migrate exit 0 -> api healthy -> proxy)" \
    "${LOCAL[@]}" up -d --wait --wait-timeout 180 api-proxy
api_cid="$("${LOCAL[@]}" ps -q api)"
proxy_cid="$("${LOCAL[@]}" ps -q api-proxy)"
expect "migrate: exited 0 before the API started" "exited 0" \
    docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$("${LOCAL[@]}" ps -aq migrate)"
expect "api: healthy (python -m payments.tools.health api)" "healthy" \
    docker inspect -f '{{.State.Health.Status}}' "$api_cid"
check "127.0.0.1:$API_PORT answers HTTP (api-proxy -> api)" wait_http "$API_PORT" /health/live
expect "GET /health/live without X-API-Key: 401 (the key guards health too)" \
    "HTTP/1.1 401 Unauthorized" http_status_line "$API_PORT" /health/live
# With the key: a hardened one-off on the host network, the key file mounted read-only.
ready_with_key() {
    docker run --rm --network host --user "$APP_USER" --read-only --cap-drop ALL \
        --security-opt no-new-privileges:true --memory 128m --pids-limit 32 \
        --mount "type=bind,source=$PWD/.secrets/api_key,target=/run/secrets/api_key,readonly" \
        "$RUNTIME_IMAGE" python -c '
import sys, urllib.request
key = open("/run/secrets/api_key").read().strip()
request = urllib.request.Request(sys.argv[1], headers={"X-API-Key": key})
with urllib.request.urlopen(request, timeout=5) as response:
    print(response.status, response.read().decode())' "http://127.0.0.1:$API_PORT/health/ready"
}
expect "GET /health/ready with the key through 127.0.0.1:$API_PORT: database up, schema at head" \
    '200 {"status":"ok"}' ready_with_key
expect "api-proxy: publishes 127.0.0.1:$API_PORT only" "8000/tcp -> 127.0.0.1:$API_PORT" docker port "$proxy_cid"
expect "api: publishes nothing itself" "" docker port "$api_cid"
hardening "api" "$api_cid"
expect "api: PID 1 is the init process, not Python" "docker-init" docker exec "$api_cid" cat /proc/1/comm
hardening "api-proxy" "$proxy_cid"
expect "api-proxy: no secrets" "" docker exec "$proxy_cid" sh -c 'ls /run/secrets 2>/dev/null || true'
expect "api: on data and ingress networks" "${PROJECT}-local_data ${PROJECT}-local_ingress" networks_of "$api_cid"
expect "api-proxy: on edge and ingress networks" "${PROJECT}-local_edge ${PROJECT}-local_ingress" networks_of "$proxy_cid"
refused "api-proxy: cannot reach PostgreSQL (not on data)" 'bad address|timed out|unreachable|refused' \
    docker exec "$proxy_cid" nc -z -w 2 postgres 5432
expect "local postgres: healthy, default privileges of migrator in place" "1" \
    "${LOCAL[@]}" exec -T postgres sh -c 'PGPASSWORD="$(cat /run/secrets/db_admin_password)" psql -X -q -At -h 127.0.0.1 -U payments_admin -d payments -c "SELECT count(*) FROM pg_default_acl d JOIN pg_roles r ON r.oid = d.defaclrole WHERE r.rolname = '"'"'migrator'"'"' AND d.defaclobjtype = '"'"'r'"'"'"'

section "Local stack: the read-only diagnostics role (payments_diag)"
# local_psql_as ROLE SECRET HOST SQL: psql in the local postgres container.
local_psql_as() {
    "${LOCAL[@]}" exec -T postgres sh -c '
        PGPASSWORD="$(cat "/run/secrets/$2")" PGCONNECT_TIMEOUT=5 \
            exec psql -X -q -At -v ON_ERROR_STOP=1 -h "$3" -U "$1" -d payments -c "$4"' \
        sh "$@"
}
local_admin() { local_psql_as payments_admin db_admin_password 127.0.0.1 "$1"; }
diag_sql() { local_psql_as payments_diag db_diag_password postgres "$1"; }
# Any role may change its own password (ALTER ROLE ... PASSWORD), and every check of the role
# below then fails on authentication; the fix is the administrator's (README, «Диагностика»).
if out="$(diag_sql "SELECT current_user" 2>&1)" && [[ "$out" == payments_diag ]]; then
    pass "payments_diag: logs in with the password of secret db_diag_password"
else
    fail "payments_diag: logs in with the password of secret db_diag_password" "$(squash <<<"$out")"
    if grep -q 'password authentication failed' <<<"$out"; then
        note "If payments_diag changed its own password: the administrator sets it again from" \
            "/run/secrets/db_diag_password through psql's \\getenv, never in argv (README.md," \
            "«Диагностика», «Роль сменила себе пароль»)."
    fi
fi
expect "payments_diag: login only, no superuser, createdb, createrole, replication or bypassrls; at most 3 connections" \
    "t|f|f|f|f|f|3" local_admin "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolconnlimit FROM pg_roles WHERE rolname = 'payments_diag'"
# Every relation of schema app, not a fixed list: the role's SELECT comes from default
# privileges on whole tables (no column grants), so a table of a later migration would be
# readable at once; it fails here until its exposure to diagnostics is decided.
expect "payments_diag: SELECT on payments and outbox, nothing else on any relation of schema app" \
    "$(printf '%s\n' 'outbox|SELECT' 'payments|SELECT')" \
    local_admin "SELECT c.relname, string_agg(p, ',' ORDER BY p) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace CROSS JOIN (VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('DELETE'), ('TRUNCATE'), ('REFERENCES'), ('TRIGGER')) pp(p) WHERE n.nspname = 'app' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND has_table_privilege('payments_diag', c.oid, p) GROUP BY 1 ORDER BY 1"
expect "payments_diag: no column grants, no sequences in schema app" "0|0" \
    local_admin "SELECT (SELECT count(*) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(a.attacl) x WHERE n.nspname = 'app' AND x.grantee = 'payments_diag'::regrole), (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'app' AND c.relkind = 'S' AND (has_sequence_privilege('payments_diag', c.oid, 'USAGE') OR has_sequence_privilege('payments_diag', c.oid, 'SELECT') OR has_sequence_privilege('payments_diag', c.oid, 'UPDATE')))"
expect "payments_diag: CONNECT only on payments (no CREATE, no TEMP), USAGE only on app (no CREATE), nothing on public, postgres or template1" \
    "t|f|f|t|f|f|f|f|f" local_admin "SELECT has_database_privilege('payments_diag', 'payments', 'CONNECT'), has_database_privilege('payments_diag', 'payments', 'CREATE'), has_database_privilege('payments_diag', 'payments', 'TEMP'), has_schema_privilege('payments_diag', 'app', 'USAGE'), has_schema_privilege('payments_diag', 'app', 'CREATE'), has_schema_privilege('payments_diag', 'public', 'USAGE'), has_schema_privilege('payments_diag', 'public', 'CREATE'), has_database_privilege('payments_diag', 'postgres', 'CONNECT'), has_database_privilege('payments_diag', 'template1', 'CONNECT')"
expect "payments_diag session: read-only by default, 5s statement and lock timeouts, UTC, search_path app, 256MB of temporary files" \
    "on|5s|5s|UTC|app|256MB" diag_sql "SELECT current_setting('default_transaction_read_only'), current_setting('statement_timeout'), current_setting('lock_timeout'), current_setting('TimeZone'), current_setting('search_path'), current_setting('temp_file_limit')"
# temp_file_limit is a superuser's parameter: unlike the defaults above the role cannot lift it,
# neither for the session nor on itself (an ALTER ROLE ... RESET ALL of its own keeps it).
refused "payments_diag: cannot SET temp_file_limit" "$DENIED" \
    diag_sql "SET temp_file_limit = -1"
refused "payments_diag: cannot ALTER ROLE ... RESET temp_file_limit on itself" "$DENIED" \
    diag_sql "BEGIN READ WRITE; ALTER ROLE payments_diag RESET temp_file_limit; COMMIT"
refused "payments_diag: cannot override temp_file_limit for its database" "$DENIED" \
    diag_sql "BEGIN READ WRITE; ALTER ROLE payments_diag IN DATABASE payments SET temp_file_limit = -1; COMMIT"
refused "payments_diag: cannot write, not even in a read-write transaction" "$DENIED" \
    diag_sql "BEGIN READ WRITE; UPDATE payments SET updated_at = now(); COMMIT"
refused "payments_diag: no temporary tables, not even in a read-write transaction" "$DENIED" \
    diag_sql "BEGIN READ WRITE; CREATE TEMP TABLE stack_check (i int); COMMIT"
refused "payments_diag: no large objects, not even in a read-write transaction" "$DENIED" \
    diag_sql "BEGIN READ WRITE; SELECT lo_create(0); COMMIT"
expect "local large objects: only the administrator may create or write them" "" \
    local_admin "$LO_WRITERS_SQL"
# Read-only transactions and the timeouts above are defaults: PostgreSQL lets payments_diag
# change its own (ALTER ROLE payments_diag [IN DATABASE ...] SET ...). Any such change fails here.
expect "local role settings: exactly those of init-db.sh, none per database or for a whole database" \
    "$(printf '%s\n' "migrator|*|$MIGRATOR_SETTINGS" "payments_api|*|$API_SETTINGS" \
        "payments_diag|*|$DIAG_SETTINGS" "payments_worker|*|$WORKER_SETTINGS")" \
    local_admin "$ROLE_SETTINGS_SQL"
expect "local roles: every attribute as init-db.sh creates them; a connection limit only for payments_diag (3)" \
    "$LOCAL_ROLES" local_admin "$ROLES_SQL"
expect "local roles: no memberships at all" "" local_admin "$MEMBERSHIPS_SQL"
check "local: up -d --wait consumer (rabbitmq healthy -> consumer healthy)" \
    "${LOCAL[@]}" up -d --wait --wait-timeout 180 consumer
expect "consumer: diagnostics default to payments_diag, apart from the worker's DB_USER" \
    "payments_diag db_diag_password" \
    "${LOCAL[@]}" exec -T consumer sh -c 'printf "%s %s" "$DIAG_DB_USER" "$DIAG_DB_PASSWORD_SECRET"'
# diag_as_role: the CLI in the consumer container with its defaults (payments_diag), until it
# sees the Publisher's LISTEN session (at most 30 s); prints its exit code and the LISTEN count.
diag_as_role() {
    "${LOCAL[@]}" exec -T consumer python -c '
import json, subprocess, sys, time
for _ in range(30):
    done = subprocess.run([sys.executable, "-m", "payments.tools.diag", "--json"],
                          capture_output=True, text=True, timeout=60)
    listening = json.loads(done.stdout)["connections"]["listening"] if done.stdout else None
    if (done.returncode, listening) == (0, 1):
        break
    time.sleep(1)
print(done.returncode, listening)'
}
expect "diag as payments_diag: every check passes, exactly one LISTEN session of the worker" \
    "0 1" diag_as_role

section "Egress: no route out except the consumer with EGRESS_INTERNAL=false ($EGRESS_TARGET)"
expect "api: no route out, no external DNS" "$NO_ROUTE" egress_exec_py "$api_cid"
for service in migrate consumer smoke qa; do
    expect "$service (one-off, EGRESS_INTERNAL default): no route out, no external DNS" \
        "$NO_ROUTE" egress_run LOCAL "$service"
done
pid1_comm() { "${LOCAL[@]}" run --rm --no-deps -T --entrypoint cat "$1" /proc/1/comm 2>/dev/null; }
for service in migrate consumer smoke qa; do
    expect "$service (one-off): PID 1 is the init process, not Python" "docker-init" pid1_comm "$service"
done
expect "webhook-mock: PID 1 is the init process, not Python" "docker-init" \
    docker exec "$("${TEST[@]}" ps -q webhook-mock)" cat /proc/1/comm
expect "webhook-mock: no route out, no external DNS" "$NO_ROUTE" \
    egress_exec_py "$("${TEST[@]}" ps -q webhook-mock)"
for service in postgres rabbitmq; do
    expect "$service: no route out, no external DNS" "$NO_ROUTE" \
        egress_exec_sh "$("${TEST[@]}" ps -q "$service")"
done
expect "local postgres: no route out, no external DNS" "$NO_ROUTE" \
    egress_exec_sh "$("${LOCAL[@]}" ps -q postgres)"
expect "local networks: data, delivery, ingress and egress internal; edge not" \
    "true true true true false" \
    internal_flags "${PROJECT}-local_data" "${PROJECT}-local_delivery" "${PROJECT}-local_ingress" \
    "${PROJECT}-local_egress" "${PROJECT}-local_edge"
note "api-proxy is on edge, which is not internal (Docker publishes ports only from such a"
note "network), so it has a route out; it holds no secrets, runs a fixed TCP relay to api:8000"
note "and is on no network but ingress and edge."
expect "EGRESS_INTERNAL=false: consumer (one-off) connects out and resolves public names" \
    "connected resolves" egress_run EGRESS consumer
expect "EGRESS_INTERNAL=false: api (one-off) still has no route out" "$NO_ROUTE" egress_run EGRESS api
expect "EGRESS_INTERNAL=false: only egress is not internal" "false true" \
    internal_flags "${PROJECT}-egress_egress" "${PROJECT}-egress_data"

section "Stop: SIGTERM through the init process"
# stop_status CID: docker stop with the compose grace period; the exit code, whether it took
# less than 10 s (a SIGKILL after the grace period would be 137 after 30 s) and whether the
# lifespan shutdown ran (api.stopped). Uvicorn re-raises SIGTERM after its graceful shutdown,
# so a clean stop exits 143 through the init process.
stop_status() {
    local started elapsed code stopped=no
    started=$(date +%s)
    docker stop -t 30 "$1" >/dev/null
    elapsed=$(($(date +%s) - started))
    code="$(docker inspect -f '{{.State.ExitCode}}' "$1")"
    docker logs "$1" 2>&1 | grep -q '"action":"api.stopped"' && stopped=yes
    if ((elapsed < 10)); then
        echo "exit $code, in time, lifespan stopped: $stopped"
    else
        echo "exit $code after ${elapsed}s, lifespan stopped: $stopped"
    fi
}
expect "api: docker stop -> SIGTERM reaches uvicorn via the init process, graceful shutdown" \
    "exit 143, in time, lifespan stopped: yes" stop_status "$api_cid"

printf '\n%d passed, %d failed\n' "$passed" "$failed"
[[ "$failed" == 0 ]]
