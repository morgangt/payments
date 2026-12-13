#!/bin/bash
# PostgreSQL first-start initialisation (spec §2.3, §7.3, §8.1, implementation plan task 1.4).
#
# Mounted into /docker-entrypoint-initdb.d of the official image (init-db.sql next to pg_hba.conf
# in /etc/postgresql, outside that directory, so the entrypoint does not run it on its own);
# runs once, on an empty data directory, as the database administrator (POSTGRES_USER,
# password from POSTGRES_PASSWORD_FILE). Creates the cluster roles with their passwords from
# /run/secrets, the per-role settings, and applies init-db.sql to POSTGRES_DB.
#
#   migrator         schema owner, runs migrations          secret db_migrator_password
#   payments_api     API runtime role                       secret db_api_password
#   payments_worker  worker runtime role                    secret db_worker_password
#   payments_diag    read-only diagnostics, payments.tools.diag (DB_DIAG_ROLE=true):
#                    SELECT only, at most 3 connections,       secret db_diag_password
#                    256 MB of temporary files per session
#   payments_test    test stack only (DB_TEST_ROLE=true):   secret db_test_password
#                    creates isolated databases and the login roles of the integration suites
#                    (members of the group payments_it); may SET ROLE to migrator, payments_api
#                    and payments_worker
#
# None of them is a superuser; only payments_test may create databases and roles. Since
# PostgreSQL 16 a CREATEROLE role manages only roles it holds ADMIN OPTION on: payments_test
# gets it on the roles it creates and on payments_it, never on the roles above or
# payments_admin, and cannot hand out SUPERUSER, REPLICATION or BYPASSRLS.
# No role but the administrator may create or write server-side large objects.
# Passwords travel to psql through its environment (\getenv), never through argv, and the
# session suppresses statement logging so a failing CREATE ROLE cannot write one to the log.
set -euo pipefail

readonly SECRETS=/run/secrets
readonly SQL_FILE="${INIT_DB_SQL:-/etc/postgresql/init-db.sql}"

fail() {
    printf 'init-db: error: %s\n' "$*" >&2
    exit 1
}

# Prints the secret with trailing whitespace (newline, CR, spaces) removed; the value must be
# the 64 hex characters tools/bootstrap.py writes. Errors name the file, never the content.
read_secret() {
    local name="$1" path="$SECRETS/$1" value
    [[ -f "$path" && -r "$path" ]] || fail "secret $name is missing or unreadable"
    value="$(<"$path")"
    value="${value%"${value##*[![:space:]]}"}"
    [[ "$value" =~ ^[0-9a-fA-F]{64}$ ]] || fail "secret $name is malformed: expected 64 hex characters"
    printf '%s' "$value"
}

psql_admin() {
    psql --no-psqlrc --no-password --set=ON_ERROR_STOP=1 --quiet \
        --username="$POSTGRES_USER" "$@"
}

[[ -f "$SQL_FILE" ]] || fail "$SQL_FILE is missing"

PW_MIGRATOR="$(read_secret db_migrator_password)"
PW_API="$(read_secret db_api_password)"
PW_WORKER="$(read_secret db_worker_password)"
export PW_MIGRATOR PW_API PW_WORKER

with_test_role=false
case "${DB_TEST_ROLE:-false}" in
    true)
        with_test_role=true
        PW_TEST="$(read_secret db_test_password)"
        export PW_TEST
        ;;
    false) ;;
    *) fail "DB_TEST_ROLE must be true or false" ;;
esac

with_diag_role=false
case "${DB_DIAG_ROLE:-false}" in
    true)
        with_diag_role=true
        PW_DIAG="$(read_secret db_diag_password)"
        export PW_DIAG
        ;;
    false) ;;
    *) fail "DB_DIAG_ROLE must be true or false" ;;
esac

# Each step is one transaction: a failure leaves nothing half-done behind. The entrypoint does
# not rerun these scripts once the data directory exists, so a partial run would otherwise stay.
psql_admin --single-transaction --file=- --dbname=postgres \
    --set=with_test_role="$with_test_role" --set=with_diag_role="$with_diag_role" <<'SQL'
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET log_min_duration_statement = -1;
SET log_min_duration_sample = -1;
SET log_transaction_sample_rate = 0;

\getenv pw_migrator PW_MIGRATOR
\getenv pw_api PW_API
\getenv pw_worker PW_WORKER

CREATE ROLE migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    PASSWORD :'pw_migrator';
CREATE ROLE payments_api LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    PASSWORD :'pw_api';
CREATE ROLE payments_worker LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    PASSWORD :'pw_worker';

-- Session defaults per role (spec §2.3), applied by the server at login, not by application
-- code. They are defaults, not limits: a session may SET them, and a role may ALTER ROLE ... SET
-- its own (PostgreSQL cannot take that from it). tools/stack_check.sh and
-- tests/integration/test_init_db_diag.py pin pg_db_role_setting to exactly these rows.
ALTER ROLE migrator SET search_path = app;
ALTER ROLE migrator SET timezone = 'UTC';
ALTER ROLE payments_api SET search_path = app;
ALTER ROLE payments_api SET timezone = 'UTC';
ALTER ROLE payments_api SET lock_timeout = '3s';
ALTER ROLE payments_api SET statement_timeout = '5s';
ALTER ROLE payments_api SET idle_in_transaction_session_timeout = '15s';
ALTER ROLE payments_worker SET search_path = app;
ALTER ROLE payments_worker SET timezone = 'UTC';
ALTER ROLE payments_worker SET lock_timeout = '5s';
ALTER ROLE payments_worker SET statement_timeout = '10s';
ALTER ROLE payments_worker SET idle_in_transaction_session_timeout = '15s';

-- The maintenance databases are not for the application roles.
REVOKE ALL ON DATABASE postgres FROM PUBLIC;
REVOKE ALL ON DATABASE template1 FROM PUBLIC;

\if :with_diag_role
\getenv pw_diag PW_DIAG
-- Diagnostics only read (payments.tools.diag). What stops writes are privileges: SELECT on
-- the tables through init-db.sql, no large objects (below), nothing else. Read-only
-- transactions and the timeouts are defaults on top that the role could change itself (SET,
-- BEGIN READ WRITE, ALTER ROLE on itself); stack_check.sh reports changed role settings.
-- A run of the CLI holds one connection; the limit, which only an administrator can change,
-- leaves room for a second run and a psql, but a leaked password cannot take the slots of the
-- services.
CREATE ROLE payments_diag LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    CONNECTION LIMIT 3 PASSWORD :'pw_diag';
ALTER ROLE payments_diag SET search_path = app;
ALTER ROLE payments_diag SET timezone = 'UTC';
ALTER ROLE payments_diag SET default_transaction_read_only = 'on';
ALTER ROLE payments_diag SET lock_timeout = '5s';
ALTER ROLE payments_diag SET statement_timeout = '5s';
ALTER ROLE payments_diag SET idle_in_transaction_session_timeout = '30s';
-- Temporary files are the one thing on disk the role can still make: a sort or hash spilling
-- out of work_mem, unbounded once the session drops its statement_timeout. The parameter is
-- the superuser's, so unlike the defaults above the role can neither SET it, nor ALTER ROLE
-- ... SET or RESET it on itself (ALTER ROLE ... RESET ALL keeps it), nor pass it at login.
-- The other roles may write tables (or own databases): a limit on temporary files would not
-- bound their disk use, and a CREATE INDEX of migrator may spill legitimately.
ALTER ROLE payments_diag SET temp_file_limit = '256MB';
\endif

\if :with_test_role
\getenv pw_test PW_TEST
-- The integration suites (tests/integration/services.py) create their own databases and their
-- own login roles for the services, run the migrations as those and drop everything at the end.
-- Their roles join payments_it, the group tools/pg_hba.conf admits from the data network;
-- createrole_self_grant gives payments_test SET and INHERIT on each, so it can arrange rows,
-- change grants and end sessions for them. SET ROLE (without inheriting privileges) to the
-- stack's own roles stays for checks against the `payments` database. ADMIN OPTION on
-- payments_it is what `CREATE ROLE ... IN ROLE payments_it` needs; it also lets payments_test
-- add any role to the group, so pg_hba.conf rejects the administrator from the network before
-- the group's line, and tools/stack_check.sh pins every membership.
CREATE ROLE payments_it NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE ROLE payments_test LOGIN CREATEDB CREATEROLE NOSUPERUSER NOREPLICATION NOBYPASSRLS
    PASSWORD :'pw_test';
GRANT migrator, payments_api, payments_worker TO payments_test WITH INHERIT FALSE, SET TRUE;
GRANT payments_it TO payments_test WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;
ALTER ROLE payments_test SET createrole_self_grant = 'set, inherit';
ALTER ROLE payments_test SET search_path = app;
ALTER ROLE payments_test SET timezone = 'UTC';
GRANT CONNECT ON DATABASE postgres TO payments_test;
-- A superuser-only setting a deadlock scenario needs in its own session (who detects a cycle).
GRANT SET ON PARAMETER deadlock_timeout TO payments_test;
\endif
SQL

unset PW_MIGRATOR PW_API PW_WORKER PW_TEST PW_DIAG

# Server-side large objects: EXECUTE on their writers belongs to PUBLIC by default, so any role
# that may connect could create and fill them (pg_largeobject lies outside every grant above)
# up to a full disk, even the read-only diagnostics role in a read-write transaction. Nothing
# here uses large objects. Function privileges are per database and the functions belong to
# this administrator, so the revoke happens here and not in init-db.sql (which the test role
# also applies): POSTGRES_DB was copied from template1 before this script ran, and template1
# passes the revoke on to every database created later (the integration tests' databases).
# The list is the one source: tests/integration/services.py reads it from here for its own
# containers. tools/stack_check.sh and tests/integration/test_init_db_diag.py do not check
# these names but every large-object function (lo_*, loread, lowrite) other than the read-only
# ones, so a writer a later PostgreSQL adds fails them until it is listed here.
readonly LO_WRITERS='lo_creat(integer), lo_create(oid), lo_from_bytea(oid, bytea),
    lo_import(text), lo_import(text, oid), lo_open(oid, integer), lo_put(oid, bigint, bytea),
    lowrite(integer, bytea), lo_truncate(integer, integer), lo_truncate64(integer, bigint),
    lo_unlink(oid)'
for database in postgres template1 "$POSTGRES_DB"; do
    psql_admin --single-transaction --dbname="$database" \
        --command="REVOKE EXECUTE ON FUNCTION $LO_WRITERS FROM PUBLIC"
done

test_grant=()
if [[ "$with_test_role" == true ]]; then
    test_grant=(--command="GRANT CONNECT ON DATABASE \"$POSTGRES_DB\" TO payments_test")
fi
# The default privileges of migrator, created in this transaction, are what the healthcheck of
# the postgres service waits for.
psql_admin --single-transaction --dbname="$POSTGRES_DB" --file="$SQL_FILE" "${test_grant[@]}"

printf 'init-db: roles and privileges of database %s are ready\n' "$POSTGRES_DB"
