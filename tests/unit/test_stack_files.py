"""Static checks of the infrastructure files: Dockerfile, PostgreSQL and RabbitMQ init.

They pin the security properties that the live check (tools/stack_check.sh) proves against
real containers, so that a careless edit fails in seconds without Docker.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from payments.settings import DiagSettings
from tests.integration.services import large_object_writers
from tests.stack_check_values import stack_check_value

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ROOT / "tools"
SECRET = "0123456789abcdef" * 4
OTHER = "fedcba9876543210" * 4


def _text(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def _sql_statements(text: str) -> list[str]:
    """SQL statements of a psql script: comments and meta-commands removed, whitespace folded.

    A meta-command after SQL on the same line (``... \\gset``) ends that statement, as in psql.
    """
    lines = [
        re.sub(r"\\[a-z]+\b.*$", ";", line.split("--", 1)[0])
        for line in text.splitlines()
        if not line.lstrip().startswith(("--", "\\"))
    ]
    return [" ".join(part.split()) for part in " ".join(lines).split(";") if part.strip()]


def _init_sh_sql() -> str:
    """The SQL heredoc of tools/init-db.sh."""
    match = re.search(r"<<'SQL'\n(.*?)\nSQL\n", _text("tools/init-db.sh"), re.DOTALL)
    assert match is not None
    return match.group(1)


# --- PostgreSQL --------------------------------------------------------------------------


@pytest.mark.case("DB-07")
def test_default_privileges_follow_the_spec() -> None:
    grants: dict[str, set[str]] = {}
    for statement in _sql_statements(_text("tools/init-db.sql")):
        match = re.fullmatch(
            r"ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA app "
            r"GRANT (.+) ON TABLES TO (\w+)",
            statement,
        )
        if match:
            grants.setdefault(match.group(2), set()).update(
                p.strip() for p in match.group(1).split(",")
            )
    assert grants == {
        "payments_worker": {"SELECT", "INSERT", "UPDATE"},
        "payments_api": {"SELECT", "INSERT"},
        "payments_diag": {"SELECT"},
    }


@pytest.mark.case("DB-07")
def test_nobody_is_granted_delete_truncate_or_ddl() -> None:
    statements = _sql_statements(_text("tools/init-db.sql")) + _sql_statements(_init_sh_sql())
    grants = [s for s in statements if re.search(r"(^|\s)GRANT\s", s)]
    assert len(grants) >= 6
    for statement in grants:
        granted = re.split(r"\s(?:ON|TO)\s", statement.split("GRANT", 1)[1], maxsplit=1)[0]
        words = set(re.findall(r"\w+", granted.upper()))
        assert not words & {"DELETE", "TRUNCATE", "ALL", "CREATE", "TRIGGER", "REFERENCES"}, (
            statement
        )


@pytest.mark.case("DB-07")
def test_alembic_version_is_read_only_for_runtime_roles() -> None:
    statements = _sql_statements(_text("tools/init-db.sql"))
    create = next(i for i, s in enumerate(statements) if s.startswith("CREATE TABLE app.alembic"))
    first_default = next(
        i for i, s in enumerate(statements) if s.startswith("ALTER DEFAULT PRIVILEGES")
    )
    assert create < first_default, "defaults would give runtime roles write access"
    assert "SET ROLE migrator" in statements[:create]
    assert (
        "GRANT SELECT ON TABLE app.alembic_version TO payments_api, payments_worker" in statements
    )
    assert "version_num varchar(32) NOT NULL" in statements[create]
    assert "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num)" in statements[create]


@pytest.mark.case("DB-07")
def test_schema_and_public_privileges() -> None:
    statements = _sql_statements(_text("tools/init-db.sql"))
    for expected in (
        'REVOKE ALL ON DATABASE :"dbname" FROM PUBLIC',
        "REVOKE ALL ON SCHEMA public FROM PUBLIC",
        "CREATE SCHEMA app AUTHORIZATION migrator",
        "REVOKE ALL ON SCHEMA app FROM PUBLIC",
        "GRANT USAGE ON SCHEMA app TO payments_api, payments_worker",
    ):
        assert expected in statements


@pytest.mark.case("DB-07")
def test_roles_have_no_elevated_attributes() -> None:
    roles = [s for s in _sql_statements(_init_sh_sql()) if s.startswith("CREATE ROLE")]
    assert [r.split()[2] for r in roles] == [
        "migrator",
        "payments_api",
        "payments_worker",
        "payments_diag",
        "payments_it",
        "payments_test",
    ]
    for role in roles:
        words = role.split()
        tester = words[2] == "payments_test"
        for attribute in ("NOSUPERUSER", "NOREPLICATION", "NOBYPASSRLS"):
            assert attribute in words, role
        # Only the test account of the test stack creates databases and (its own) roles.
        assert ("CREATEDB" in words) == tester
        assert ("CREATEROLE" in words) == tester
        assert ("NOCREATEROLE" in words) == (not tester)
        if words[2] == "payments_it":
            assert "NOLOGIN" in words and "PASSWORD" not in words
        else:
            assert re.search(r"PASSWORD :'pw_\w+'$", role), "password must be a psql variable"


def test_test_account_rights_are_scoped_to_its_own_roles() -> None:
    """payments_test administers payments_it only; the stack's roles it may just SET ROLE to."""
    sql = _sql_statements(_init_sh_sql())
    grants = [s for s in sql if s.startswith("GRANT") and " TO payments_test" in s]
    assert grants == [
        "GRANT migrator, payments_api, payments_worker TO payments_test WITH INHERIT FALSE, "
        "SET TRUE",
        "GRANT payments_it TO payments_test WITH ADMIN TRUE, INHERIT FALSE, SET FALSE",
        "GRANT CONNECT ON DATABASE postgres TO payments_test",
        "GRANT SET ON PARAMETER deadlock_timeout TO payments_test",
    ]
    assert "ALTER ROLE payments_test SET createrole_self_grant = 'set, inherit'" in sql
    test_branch = _init_sh_sql().split("\\if :with_test_role", 1)[1].split("\\endif", 1)[0]
    for name in ("payments_it", "payments_test", "createrole_self_grant", "deadlock_timeout"):
        assert name not in _init_sh_sql().replace(test_branch, ""), name


def test_role_session_settings_follow_spec_2_3() -> None:
    settings: dict[str, dict[str, str]] = {}
    for statement in _sql_statements(_init_sh_sql()):
        match = re.fullmatch(r"ALTER ROLE (\w+) SET (\w+) = '?([^']+)'?", statement)
        if match:
            settings.setdefault(match.group(1), {})[match.group(2)] = match.group(3)
    assert settings["payments_api"] == {
        "search_path": "app",
        "timezone": "UTC",
        "lock_timeout": "3s",
        "statement_timeout": "5s",
        "idle_in_transaction_session_timeout": "15s",
    }
    assert settings["payments_worker"] == {
        "search_path": "app",
        "timezone": "UTC",
        "lock_timeout": "5s",
        "statement_timeout": "10s",
        "idle_in_transaction_session_timeout": "15s",
    }
    assert settings["migrator"] == {"search_path": "app", "timezone": "UTC"}
    # Diagnostics never write: read-only by default, and nothing to write with anyway.
    assert settings["payments_diag"] == {
        "search_path": "app",
        "timezone": "UTC",
        "default_transaction_read_only": "on",
        "lock_timeout": "5s",
        "statement_timeout": "5s",
        "idle_in_transaction_session_timeout": "30s",
        # A superuser's parameter: the one setting the role cannot change or drop itself.
        "temp_file_limit": "256MB",
    }
    # Nobody else gets a limit on temporary files: they may write tables anyway.
    assert [role for role, values in settings.items() if "temp_file_limit" in values] == [
        "payments_diag"
    ]


def test_only_the_diagnostics_role_has_a_connection_limit() -> None:
    limits = {
        role.split()[2]: match.group(1)
        for role in _sql_statements(_init_sh_sql())
        if role.startswith("CREATE ROLE")
        and (match := re.search(r"\bCONNECTION LIMIT (\d+)\b", role)) is not None
    }
    # One CLI run holds one connection; a leaked password cannot take the services' slots.
    assert limits == {"payments_diag": "3"}


def test_diagnostics_run_as_the_read_only_role_in_the_local_stack_only() -> None:
    def diag_env(name: str) -> dict[str, dict[str, str]]:
        services = yaml.safe_load(_text(name))["services"]
        found = {
            service: {
                key: value
                for key, value in (spec.get("environment") or {}).items()
                if key.startswith("DIAG_")
            }
            for service, spec in services.items()
        }
        return {service: env for service, env in found.items() if env}

    expected = {"DIAG_DB_USER": "payments_diag", "DIAG_DB_PASSWORD_SECRET": "db_diag_password"}
    assert diag_env("compose.yaml") == {"consumer": expected}
    assert diag_env("compose.test.yaml") == {}  # no such role there
    # The CLI's own defaults say the same, so a missing variable cannot fall back to the worker.
    defaults = DiagSettings.model_fields
    assert {
        "DIAG_DB_USER": defaults["diag_db_user"].default,
        "DIAG_DB_PASSWORD_SECRET": defaults["diag_db_password_secret"].default,
    } == expected


def test_init_script_passes_passwords_through_the_environment() -> None:
    script = _text("tools/init-db.sh")
    assert re.search(r"[0-9a-fA-F]{64}", script) is None
    for variable in ("PW_MIGRATOR", "PW_API", "PW_WORKER", "PW_TEST", "PW_DIAG"):
        assert f"\\getenv pw_{variable[3:].lower()} {variable}" in script
    assert "--set=pw" not in script and "-v pw" not in script
    assert "SET log_min_error_statement = 'panic';" in script


# What a session that sets a password turns off first: no log line of any kind may carry the
# statement (an error, a slow statement, a sampled one, a sampled transaction).
QUIET_LOG = (
    "SET log_statement = 'none';",
    "SET log_min_error_statement = 'panic';",
    "SET log_min_duration_statement = -1;",
    "SET log_min_duration_sample = -1;",
    "SET log_transaction_sample_rate = 0;",
)


def test_sessions_that_set_passwords_log_no_statement_whatever_the_settings() -> None:
    """tools/init-db.sh and the README's command that sets payments_diag's password again."""
    init = _text("tools/init-db.sh")
    readme = _text("README.md")
    (fix,) = [
        block
        for block in re.findall(r"^```bash\n(.*?)\n```$", readme, re.DOTALL | re.MULTILINE)
        if "ALTER ROLE payments_diag PASSWORD" in block
    ]
    for where, text in (("tools/init-db.sh", init), ("README.md", fix)):
        assert "\n".join(QUIET_LOG) + "\n" in text, where
        # ... before the first \getenv, i.e. before any password reaches the session
        assert text.index(QUIET_LOG[-1]) < text.index("\\getenv pw_"), where


def test_init_script_runs_each_step_in_one_transaction() -> None:
    calls = [
        line.strip()
        for line in _text("tools/init-db.sh").splitlines()
        if line.strip().startswith("psql_admin --")
    ]
    assert len(calls) == 3
    assert all("--single-transaction" in call for call in calls)
    assert '--file="$SQL_FILE"' in calls[-1]  # last: the healthcheck waits for its effects


def test_large_object_writers_are_revoked_in_template1_and_the_main_database() -> None:
    text = _text("tools/init-db.sh")
    assert 'for database in postgres template1 "$POSTGRES_DB"; do' in text
    assert "REVOKE EXECUTE ON FUNCTION $LO_WRITERS FROM PUBLIC" in text
    listed = re.search(r"readonly LO_WRITERS='([^']*)'", text)
    assert listed is not None
    names = {item.split("(")[0].strip() for item in re.split(r",\s*(?![^()]*\))", listed[1])}
    assert names == {
        "lo_creat",
        "lo_create",
        "lo_from_bytea",
        "lo_import",
        "lo_open",
        "lo_put",
        "lowrite",
        "lo_truncate",
        "lo_truncate64",
        "lo_unlink",
    }


def test_the_large_object_writers_are_listed_once() -> None:
    """init-db.sh holds the list; the suites' containers read it from there, and the README's
    commands for an older stack repeat it word for word."""
    listed = re.search(r"readonly LO_WRITERS='([^']*)'", _text("tools/init-db.sh"))
    assert listed is not None
    assert large_object_writers() == " ".join(listed[1].split())
    readme = " ".join(_text("README.md").split())
    assert f"REVOKE EXECUTE ON FUNCTION {large_object_writers()} FROM PUBLIC" in readme


def test_stack_check_looks_for_any_large_object_function_but_the_read_only_ones() -> None:
    sql = stack_check_value("LO_WRITERS_SQL")
    assert "p.proname ~ '^lo(_|read$|write$)'" in sql
    # The readers are exempt by name only in pg_catalog: lo_get of another schema is a writer
    # for all this check knows.
    readers = re.search(
        r"AND NOT \(p\.pronamespace = 'pg_catalog'::regnamespace AND p\.proname IN \(([^)]*)\)\)",
        sql,
    )
    assert readers is not None
    assert {name.strip(" '") for name in readers[1].split(",")} == {
        "lo_close",
        "lo_get",
        "loread",
        "lo_lseek",
        "lo_lseek64",
        "lo_tell",
        "lo_tell64",
    }
    assert "lo_creat" not in sql  # no list of writers to fall behind PostgreSQL


def test_stack_check_pins_the_role_settings_of_the_init_script_in_any_order() -> None:
    """Its pins are init-db.sh's settings sorted, as its SQL prints a row's settings."""
    canonical = {"timezone": "TimeZone"}  # the name pg_db_role_setting stores
    settings: dict[str, list[str]] = {}
    for statement in _sql_statements(_init_sh_sql()):
        match = re.fullmatch(r"ALTER ROLE (\w+) SET (\w+) = '?([^']+)'?", statement)
        if match:
            name = canonical.get(match[2], match[2])
            settings.setdefault(match[1], []).append(f"{name}={match[3]}")
    pins = {
        "migrator": "MIGRATOR_SETTINGS",
        "payments_api": "API_SETTINGS",
        "payments_worker": "WORKER_SETTINGS",
        "payments_diag": "DIAG_SETTINGS",
        "payments_test": "TEST_SETTINGS",
    }
    assert {role: stack_check_value(name) for role, name in pins.items()} == {
        role: ",".join(sorted(values)) for role, values in settings.items()
    }
    # Byte order, as Python sorts: "TimeZone" before the lower-case names in any locale.
    assert 'ORDER BY c COLLATE "C"' in stack_check_value("ROLE_SETTINGS_SQL")


def test_stack_check_pins_every_membership_in_the_stacks_roles() -> None:
    """Only the granted role is filtered by name: a member such as pg_monitor still shows."""
    sql = stack_check_value("MEMBERSHIPS_SQL")
    assert "WHERE r.rolname !~ '^pg_' ORDER BY" in sql
    assert "m.rolname !~" not in sql


# --- stack_check.sh: the probe that makes the administrator a member of payments_it ---------


def _admin_in_group_probe(
    tmp_path: Path, *, admitted: bool = False, interrupt: str = "", fail: str = ""
) -> tuple[int, list[str]]:
    """ADMIN_IN_GROUP_PROBE under sh with psql and cat stubbed: its exit code and what it ran
    (the -c of payments_test, "admin" for the administrator's login). ``interrupt`` names the
    signal sent to the script during that login; ``fail`` names the statement whose psql
    fails."""
    log = tmp_path / "psql.log"
    refusal = "password authentication failed" if admitted else "pg_hba.conf rejects connection"
    stubs = f"""
cat() {{ :; }}
psql() {{
    case "$*" in
        *"-U payments_admin"*)
            echo admin >>"{log}"
            {f"kill -{interrupt} $$" if interrupt else ":"}
            echo "FATAL: {refusal}"
            return 2 ;;
    esac
    shift $(($# - 1))
    echo "$1" >>"{log}"
    case "$1" in "{fail or "-"}") return 3 ;; esac
}}
"""
    result = subprocess.run(
        ["sh", "-c", stubs + stack_check_value("ADMIN_IN_GROUP_PROBE")],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    return result.returncode, log.read_text(encoding="utf-8").splitlines()


GRANT = "GRANT payments_it TO payments_admin"
REVOKE = "REVOKE payments_it FROM payments_admin"


def test_the_probe_passes_when_pg_hba_refuses_the_member_and_takes_the_grant_back(
    tmp_path: Path,
) -> None:
    assert _admin_in_group_probe(tmp_path) == (0, [GRANT, "admin", REVOKE])


def test_the_probe_fails_when_the_member_gets_through_and_still_takes_the_grant_back(
    tmp_path: Path,
) -> None:
    assert _admin_in_group_probe(tmp_path, admitted=True) == (1, [GRANT, "admin", REVOKE])


@pytest.mark.parametrize(("signal", "code"), [("INT", 130), ("TERM", 143), ("HUP", 129)])
def test_an_interrupted_probe_takes_the_grant_back(tmp_path: Path, signal: str, code: int) -> None:
    """A signal while the administrator logs in: the membership does not stay, and the exit
    code is the shell's own for that signal (128 + its number)."""
    assert _admin_in_group_probe(tmp_path, interrupt=signal) == (code, [GRANT, "admin", REVOKE])


def test_every_probe_of_stack_check_exits_with_the_code_of_its_signal() -> None:
    """The probe that creates stack_check_it is inline; both trap the three signals alike."""
    script = _text("tools/stack_check.sh")
    traps = re.findall(r"^ *trap (\"exit \d+\" \w+(?: \w+)*)$", script, re.MULTILINE)
    assert traps == ['"exit 130" INT', '"exit 143" TERM', '"exit 129" HUP'] * 2


def test_a_failed_revoke_fails_the_probe(tmp_path: Path) -> None:
    assert _admin_in_group_probe(tmp_path, fail=REVOKE) == (1, [GRANT, "admin", REVOKE])


def test_a_failed_grant_fails_the_probe_without_a_login(tmp_path: Path) -> None:
    # The REVOKE of a membership that was never granted is a warning in PostgreSQL, not an error.
    assert _admin_in_group_probe(tmp_path, fail=GRANT) == (1, [GRANT, REVOKE])


@pytest.mark.parametrize("name", ["compose.yaml", "compose.test.yaml"])
def test_postgres_is_healthy_only_after_the_last_init_step(name: str) -> None:
    # The default privileges are created last, in the transaction of init-db.sql.
    test = yaml.safe_load(_text(name))["services"]["postgres"]["healthcheck"]["test"]
    assert "pg_default_acl" in test[1]
    assert "rolname = 'migrator'" in test[1]
    statements = _sql_statements(_text("tools/init-db.sql"))
    assert statements[-2].startswith("ALTER DEFAULT PRIVILEGES FOR ROLE migrator IN SCHEMA app")


@pytest.mark.parametrize("name", ["compose.yaml", "compose.test.yaml"])
def test_rabbitmq_distribution_listens_on_loopback_only(name: str) -> None:
    env = yaml.safe_load(_text(name))["services"]["rabbitmq"]["environment"]
    assert env["ERL_EPMD_ADDRESS"] == "127.0.0.1"
    assert "inet_dist_use_interface {127,0,0,1}" in env["RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS"]
    assert env["RABBITMQ_NODENAME"] == "rabbit@localhost"


def test_pg_hba_accepts_scram_only() -> None:
    rules = [
        line.split()
        for line in _text("tools/pg_hba.conf").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert {rule[-1] for rule in rules} == {"scram-sha-256", "reject"}
    assert rules[-2:] == [
        ["local", "all", "all", "reject"],
        ["host", "all", "all", "all", "reject"],
    ]
    admin = [rule for rule in rules if rule[2] == "payments_admin"]
    assert [rule[3] if rule[0] == "host" else "socket" for rule in admin] == [
        "socket",
        "127.0.0.1/32",
        "::1/128",
        "all",
    ]
    app = next(rule for rule in rules if "payments_api" in rule[2])
    assert app[3] == "samenet"
    # The login roles of the integration suites, by group membership: from `data` only.
    groups = [index for index, rule in enumerate(rules) if rule[2].startswith("+")]
    assert [rules[index] for index in groups] == [
        ["host", "all", "+payments_it", "samenet", "scram-sha-256"]
    ]
    # The administrator is rejected before any group line could admit it from the network:
    # payments_test, which administers payments_it, can make it a member.
    reject = rules.index(["host", "all", "payments_admin", "all", "reject"])
    assert reject < groups[0]
    assert all(
        rule[0] == "local" or rule[3] in {"127.0.0.1/32", "::1/128"}
        for rule in rules[:reject]
        if "payments_admin" in rule[2].split(",") or rule[2] == "all"
    )


@pytest.mark.parametrize(
    "script", ["init-db.sh", "rabbitmq-entrypoint.sh", "bootstrap-entrypoint.sh"]
)
def test_scripts_are_executable_and_strict(script: str) -> None:
    path = TOOLS / script
    assert path.stat().st_mode & stat.S_IXUSR
    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "#!/bin/bash"
    assert "set -euo pipefail" in lines


# --- RabbitMQ ----------------------------------------------------------------------------


def _definitions(name: str) -> dict[str, Any]:
    data = json.loads(_text(f"tools/{name}"))
    assert isinstance(data, dict)
    return data


@pytest.mark.case("OPS-03")
@pytest.mark.parametrize("name", ["rabbitmq-definitions.json", "rabbitmq-definitions-test.json"])
def test_definitions_have_no_guest_and_one_vhost(name: str) -> None:
    data = _definitions(name)
    users = {user["name"]: user for user in data["users"]}
    assert "guest" not in users
    assert data["vhosts"] == [{"name": "payments"}]
    assert data["permissions"] == [
        {
            "user": "payments",
            "vhost": "payments",
            "configure": "^payments\\.",
            "write": "^payments\\.",
            "read": "^payments\\.",
        }
    ]
    assert users["payments"]["tags"] == []
    for user in users.values():
        assert "password" not in user
        assert re.fullmatch(r"@AMQP_\w*PASSWORD_HASH@", user["password_hash"])
        assert user["hashing_algorithm"] == "rabbit_password_hashing_sha256"
    # The application declares its own topology (spec §5.1).
    assert data["queues"] == data["exchanges"] == data["bindings"] == data["policies"] == []


def test_only_the_test_definitions_have_the_test_account() -> None:
    local = {u["name"] for u in _definitions("rabbitmq-definitions.json")["users"]}
    test = {u["name"]: u for u in _definitions("rabbitmq-definitions-test.json")["users"]}
    assert local == {"payments"}
    assert set(test) == {"payments", "payments_test"}
    assert test["payments_test"]["tags"] == ["administrator"]


def test_rabbitmq_conf_loads_the_rendered_definitions() -> None:
    conf = {
        key.strip(): value.strip()
        for key, _, value in (
            line.partition("=")
            for line in _text("tools/rabbitmq.conf").splitlines()
            if line.strip() and not line.startswith("#")
        )
    }
    assert conf["load_definitions"] == "/run/rabbitmq-init/definitions.json"
    assert conf["loopback_users.guest"] == "true"
    assert 'OUTPUT_DIR="${AMQP_DEFINITIONS_DIR:-/run/rabbitmq-init}"' in _text(
        "tools/rabbitmq-entrypoint.sh"
    )


def _verify_rabbit_hash(encoded: str, password: str) -> bool:
    raw = base64.b64decode(encoded, validate=True)
    salt, digest = raw[:4], raw[4:]
    return len(raw) == 36 and hashlib.sha256(salt + password.encode()).digest() == digest


def _render(
    tmp_path: Path,
    secrets: dict[str, bytes],
    template: str = "rabbitmq-definitions.json",
    **env: str,
) -> subprocess.CompletedProcess[str]:
    secrets_dir = tmp_path / "secrets"
    out_dir = tmp_path / "out"
    bin_dir = tmp_path / "bin"
    for directory in (secrets_dir, out_dir, bin_dir):
        directory.mkdir(parents=True, exist_ok=True)
    for name, content in secrets.items():
        (secrets_dir / name).write_bytes(content)
    # The stand-in for the image's entrypoint must not be a file of its own: /tmp of the qa
    # container is noexec. It is a link to sh (on an executable mount), so the wrapper's
    # `exec docker-entrypoint.sh rabbitmq-server` makes sh read ./rabbitmq-server.
    shell = shutil.which("sh")
    assert shell is not None
    (bin_dir / "docker-entrypoint.sh").symlink_to(shell)
    (tmp_path / "rabbitmq-server").write_text(
        'echo "handed over: $0 $*"\n'
        'printf %s "${RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS-}" > erl-args\n',
        encoding="utf-8",
    )
    return subprocess.run(
        ["bash", str(TOOLS / "rabbitmq-entrypoint.sh"), "rabbitmq-server"],
        cwd=tmp_path,
        env={
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "SECRETS_DIR": str(secrets_dir),
            "AMQP_DEFINITIONS_DIR": str(out_dir),
            "AMQP_DEFINITIONS_TEMPLATE": str(TOOLS / template),
            **env,
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize("content", [SECRET, SECRET + "\n", SECRET + "\r\n", SECRET + " \t\n"])
def test_rabbitmq_entrypoint_renders_a_verifiable_hash(tmp_path: Path, content: str) -> None:
    result = _render(tmp_path, {"amqp_password": content.encode()})
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "handed over: rabbitmq-server"
    rendered = tmp_path / "out" / "definitions.json"
    assert stat.S_IMODE(rendered.stat().st_mode) == 0o600
    assert not (tmp_path / "out" / "definitions.json.tmp").exists()
    text = rendered.read_text(encoding="utf-8")
    assert SECRET not in text
    (user,) = json.loads(text)["users"]
    assert _verify_rabbit_hash(user["password_hash"], SECRET)
    assert not _verify_rabbit_hash(user["password_hash"], OTHER)


def test_rabbitmq_entrypoint_salts_every_run(tmp_path: Path) -> None:
    hashes = set()
    for run in range(3):
        result = _render(tmp_path / str(run), {"amqp_password": SECRET.encode()})
        assert result.returncode == 0, result.stderr
        rendered = json.loads((tmp_path / str(run) / "out" / "definitions.json").read_text())
        hashes.add(rendered["users"][0]["password_hash"])
    assert len(hashes) == 3


def test_rabbitmq_entrypoint_renders_the_test_account(tmp_path: Path) -> None:
    result = _render(
        tmp_path,
        {"amqp_password": SECRET.encode(), "amqp_test_password": OTHER.encode()},
        template="rabbitmq-definitions-test.json",
        AMQP_TEST_USER="true",
    )
    assert result.returncode == 0, result.stderr
    users = {
        u["name"]: u
        for u in json.loads((tmp_path / "out" / "definitions.json").read_text())["users"]
    }
    assert _verify_rabbit_hash(users["payments"]["password_hash"], SECRET)
    assert _verify_rabbit_hash(users["payments_test"]["password_hash"], OTHER)


@pytest.mark.parametrize(
    ("env", "erl_args"),
    [
        ({}, ""),
        (
            {"AMQP_TEST_USER": "true", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "-kernel x 1"},
            "-kernel x 1 -rabbit collect_statistics_interval 250",
        ),
        ({"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "-kernel x 1"}, "-kernel x 1"),
    ],
)
def test_only_the_test_broker_publishes_counters_often(
    tmp_path: Path, env: dict[str, str], erl_args: str
) -> None:
    """The integration suites read queue depths from the management API of the test stack's
    broker; elsewhere the default interval stays."""
    test = env.get("AMQP_TEST_USER") == "true"
    result = _render(
        tmp_path,
        {"amqp_password": SECRET.encode(), "amqp_test_password": OTHER.encode()},
        template="rabbitmq-definitions-test.json" if test else "rabbitmq-definitions.json",
        **env,
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "erl-args").read_text(encoding="utf-8").strip() == erl_args


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    ("secrets", "env", "message"),
    [
        ({}, {}, "secret amqp_password is missing"),
        ({"amqp_password": b"short"}, {}, "secret amqp_password is malformed"),
        ({"amqp_password": b" " + SECRET.encode()}, {}, "malformed"),
        ({"amqp_password": SECRET.encode() + b"x"}, {}, "malformed"),
        ({"amqp_password": SECRET.encode()}, {"AMQP_TEST_USER": "yes"}, "must be true or false"),
        ({"amqp_password": SECRET.encode()}, {"AMQP_TEST_USER": "true"}, "amqp_test_password"),
    ],
)
def test_rabbitmq_entrypoint_refuses_bad_input(
    tmp_path: Path, secrets: dict[str, bytes], env: dict[str, str], message: str
) -> None:
    result = _render(tmp_path, secrets, **env)
    assert result.returncode == 1
    assert message in result.stderr
    assert "handed over" not in result.stdout
    assert SECRET not in result.stderr + result.stdout
    assert not (tmp_path / "out" / "definitions.json").exists()


def test_rabbitmq_entrypoint_refuses_a_leftover_placeholder(tmp_path: Path) -> None:
    result = _render(
        tmp_path, {"amqp_password": SECRET.encode()}, template="rabbitmq-definitions-test.json"
    )
    assert result.returncode == 1
    assert "still has a placeholder" in result.stderr
    assert not list((tmp_path / "out").iterdir())


# --- Dockerfile --------------------------------------------------------------------------


def test_dockerfile_targets_and_pins() -> None:
    dockerfile = _text("Dockerfile")
    stages = re.findall(r"^FROM \S+ AS (\w+)$", dockerfile, re.MULTILINE)
    assert stages == ["base", "build", "runtime", "mock", "qa", "bootstrap"]
    assert re.search(
        r"^ARG PYTHON_IMAGE=python:3\.14\.\d+-slim-\w+@sha256:[0-9a-f]{64}$",
        dockerfile,
        re.MULTILINE,
    )
    assert "latest" not in dockerfile
    assert "ADD " not in dockerfile
    assert "--require-hashes" in dockerfile
    assert dockerfile.count("uv sync --frozen") == 2


def _stage(name: str) -> str:
    dockerfile = _text("Dockerfile")
    start = dockerfile.index(f" AS {name}\n")
    end = dockerfile.find("\nFROM ", start)
    return dockerfile[start : end if end != -1 else None]


@pytest.mark.parametrize("name", ["runtime", "mock", "qa"])
def test_shipped_stages_run_unprivileged(name: str) -> None:
    users = re.findall(r"^USER (\S+)$", _stage(name), re.MULTILINE)
    assert users[-1:] == ["app"]


def test_runtime_has_no_dev_tools_or_uv() -> None:
    runtime = _stage("runtime")
    assert "--from=build /opt/venv" in runtime
    assert "/opt/uv" not in runtime
    assert "COPY . ." not in runtime
    assert "uv sync --frozen --no-dev" in _stage("build")


def _dockerignore_regex(pattern: str) -> str:
    """A .dockerignore pattern as a regex: ``**`` any depth, ``*``/``?`` within one segment."""
    out = ""
    i = 0
    while i < len(pattern):
        if pattern.startswith("**", i):
            out += ".*"
            i += 2
            if pattern.startswith("/", i):
                out += "/?"
                i += 1
            continue
        char = pattern[i]
        out += "[^/]*" if char == "*" else "[^/]" if char == "?" else re.escape(char)
        i += 1
    return out


def _excluded(path: str) -> bool:
    """Docker's rule: the last pattern matching the path or one of its parents wins."""
    lines = [line.strip() for line in _text(".dockerignore").splitlines()]
    excluded = False
    parents = ["/".join(path.split("/")[:n]) for n in range(1, path.count("/") + 2)]
    for line in lines:
        if not line or line.startswith("#"):
            continue
        negate = line.startswith("!")
        regex = _dockerignore_regex(line.removeprefix("!").strip("/"))
        if any(re.fullmatch(regex, parent) for parent in parents):
            excluded = not negate
    return excluded


@pytest.mark.parametrize(
    "path",
    [
        "docs/payments-test-plan-v1.2.md",
        "docs/payments-spec-v1.2.md",
        "src/payments/settings.py",
        "tests/unit/test_stack_files.py",
        "mock/webhook_mock/__init__.py",
        "migrations/alembic.ini",
        "tools/compose_policy.py",
        "Dockerfile",
        "pyproject.toml",
        "uv.lock",
        ".env.example",
    ],
)
def test_qa_build_context_includes(path: str) -> None:
    # tests/meta/test_matrix.py reads the test plan inside the qa image, test_check_cases.py
    # the spec.
    assert (ROOT / path).exists(), path
    assert not _excluded(path)


@pytest.mark.parametrize(
    "path",
    [
        ".secrets/api_key",
        ".secrets-test/db_test_password",
        "mock/.secrets/api_key",
        ".env",
        ".env.local",
        ".git/config",
        ".venv/bin/python",
        "docs/payments-implementation-plan-v1.2.md",
        "artifacts/coverage.json",
        "src/payments/__pycache__/settings.cpython-314.pyc",
        "server.key",
    ],
)
def test_build_context_excludes(path: str) -> None:
    assert _excluded(path)


def test_secrets_never_enter_the_build_context() -> None:
    ignored = set(_text(".dockerignore").split())
    assert {".secrets", ".secrets-test", "**/.secrets", "**/.secrets-test", ".git"} <= ignored
    assert {".env*", "!.env.example", ".claude"} <= ignored
    gitignored = set(_text(".gitignore").split())
    assert {".secrets/", ".secrets-test/", ".env"} <= gitignored


# --- stack_check.sh: helpers ------------------------------------------------------------------


def _stack_check_function(name: str) -> str:
    """The definition of shell function ``name`` in tools/stack_check.sh, as written there."""
    script = _text("tools/stack_check.sh")
    one_line = re.search(rf"^{name}\(\) \{{.*\}}$", script, re.MULTILINE)
    if one_line:
        return one_line[0]
    block = re.search(rf"^{name}\(\) \{{\n.*?^\}}$", script, re.MULTILINE | re.DOTALL)
    assert block is not None, name
    return block[0]


def test_a_note_prints_every_argument() -> None:
    """A note may be split over several arguments, as the one about diag's password is."""
    result = subprocess.run(
        ["bash", "-c", _stack_check_function("note") + '\nnote "first part" "second" "third"'],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    assert result.stdout == "NOTE  first part second third\n"


def test_every_note_of_stack_check_is_printed_whole() -> None:
    script = _text("tools/stack_check.sh")
    assert re.search(r"^ *note \S.*\\$", script, re.MULTILINE)  # a note over several lines
    assert "printf 'NOTE  %s\\n' \"$*\"" in _stack_check_function("note")


# --- bootstrap from the host: never past a symbolic link -----------------------------------


BOOT_DIRS = (".secrets", ".secrets-test", "artifacts")


def _bootstrap_run(tmp_path: Path, link: str | None) -> subprocess.CompletedProcess[str]:
    """stack_check.sh's bootstrap_run in ``tmp_path`` with docker stubbed; ``link`` is made a
    symbolic link to an empty directory elsewhere."""
    for name in BOOT_DIRS:
        if name == link:
            elsewhere = tmp_path / "elsewhere"
            elsewhere.mkdir()
            (tmp_path / name).symlink_to(elsewhere)
        else:
            (tmp_path / name).mkdir()
    log = tmp_path / "docker.log"
    script = "\n".join(
        [
            f'docker() {{ echo "docker $*" >> "{log}"; }}',
            "BOOT=(docker compose -p stack-check-bootstrap -f compose.bootstrap.yaml)",
            _stack_check_function("bootstrap_run"),
            "bootstrap_run bootstrap-test",
        ]
    )
    return subprocess.run(
        ["bash", "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


@pytest.mark.parametrize("link", BOOT_DIRS)
def test_stack_check_runs_no_bootstrap_past_a_symbolic_link(tmp_path: Path, link: str) -> None:
    result = _bootstrap_run(tmp_path, link)
    assert result.returncode == 1
    assert result.stderr == f"{link} is a symbolic link: bootstrap-test not run\n"
    assert not (tmp_path / "docker.log").exists()


def test_stack_check_runs_bootstrap_when_no_directory_is_a_link(tmp_path: Path) -> None:
    result = _bootstrap_run(tmp_path, None)
    assert result.returncode == 0, result.stderr
    boot = "docker compose -p stack-check-bootstrap -f compose.bootstrap.yaml"
    log = (tmp_path / "docker.log").read_text(encoding="utf-8")
    assert log == f"{boot} run --rm bootstrap-test\n"


def test_every_bootstrap_on_the_host_goes_through_the_symlink_guard() -> None:
    """Each shell script of tools/ that runs a service of compose.bootstrap.yaml does it only
    in stack_check.sh's bootstrap_run (the README's blocks: tests/unit/test_readme.py)."""
    runs: dict[str, list[str]] = {}
    for script in sorted(TOOLS.glob("*.sh")):
        if script.name == "bootstrap-entrypoint.sh":  # runs in the container, not on the host
            continue
        lines = [
            line.strip()
            for line in script.read_text(encoding="utf-8").splitlines()
            if not line.lstrip().startswith("#")
            and (
                "bootstrap_run" in line
                or (re.search(r"\brun\b", line) and re.search(r"bootstrap|BOOT\b", line))
            )
        ]
        if lines:
            runs[script.name] = lines
    assert runs == {
        "stack_check.sh": [
            "bootstrap_run() {",
            '"${BOOT[@]}" run --rm "$1"',
            'check "bootstrap-test creates or keeps .secrets-test/" bootstrap_run bootstrap-test',
            "bootstrap_summary() { bootstrap_run bootstrap-test 2>/dev/null | tail -n 1; }",
            'check "bootstrap creates or keeps .secrets/ (for the local stack)" '
            "bootstrap_run bootstrap",
        ]
    }
    guard = _stack_check_function("bootstrap_run")
    assert "for dir in .secrets .secrets-test artifacts; do" in guard
    assert guard.index('if test -L "$dir"; then') < guard.index('"${BOOT[@]}" run --rm "$1"')
    # Otherwise BOOT only builds and cleans up (down), which mount nothing.
    script = _text("tools/stack_check.sh")
    uses = re.findall(r'"\$\{BOOT\[@\]\}" (\w+)', script)
    assert sorted(uses) == ["build", "down", "run"]


def test_nothing_of_the_bootstrap_names_may_be_committed() -> None:
    """A tracked symlink .secrets, .secrets-test or artifacts would reach every clone: the
    names are ignored as files too, not only as directories, and stack_check.sh asks git."""
    ignored = _text(".gitignore").splitlines()
    for name in BOOT_DIRS:
        assert f"/{name}" in ignored
    assert "git ls-files -- .secrets .secrets-test artifacts" in _text("tools/stack_check.sh")


# --- stack_check.sh: the role pin ----------------------------------------------------------


ROLE_ATTRIBUTES = (
    "rolcanlogin",
    "rolpassword IS NULL",
    "rolsuper",
    "rolinherit",
    "rolcreaterole",
    "rolcreatedb",
    "rolreplication",
    "rolbypassrls",
    "rolconnlimit",
    "coalesce(rolvaliduntil::text, 'none')",
)


def test_stack_check_pins_every_attribute_of_every_role() -> None:
    sql = stack_check_value("ROLES_SQL")
    columns, _, rest = sql.removeprefix("SELECT rolname, ").partition(" FROM pg_authid")
    assert columns == ", ".join(ROLE_ATTRIBUTES)
    assert rest == " WHERE rolname !~ '^pg_' ORDER BY 1"
    script = _text("tools/stack_check.sh")
    assert '"$TEST_ROLES" admin "$ROLES_SQL"' in script
    assert '"$LOCAL_ROLES" local_admin "$ROLES_SQL"' in script
    assert "SELECT rolname, rolsuper" not in script  # no partial pin of the roles left


def _pinned_roles(name: str) -> dict[str, dict[str, str]]:
    return {
        row.split("|")[0]: dict(zip(ROLE_ATTRIBUTES, row.split("|")[1:], strict=True))
        for row in stack_check_value(name).splitlines()
    }


@pytest.mark.parametrize(
    ("name", "extra"), [("TEST_ROLES", "payments_test"), ("LOCAL_ROLES", "payments_diag")]
)
def test_the_role_pins_are_those_init_db_creates(name: str, extra: str) -> None:
    """Every CREATE ROLE of init-db.sh: what it says explicitly, the defaults otherwise."""
    roles = _pinned_roles(name)
    app = {"migrator", "payments_api", "payments_worker", extra}
    assert set(roles) == app | {"payments_admin"} | (
        {"payments_it"} if extra == "payments_test" else set()
    )
    created = {
        match[1]: match[2].split()
        for match in re.finditer(r"CREATE ROLE (\w+) ([^;]*?)(?: PASSWORD|;)", _init_sh_sql())
    }
    words = {
        "rolcanlogin": ("LOGIN", "NOLOGIN"),
        "rolsuper": ("SUPERUSER", "NOSUPERUSER"),
        "rolinherit": ("INHERIT", "NOINHERIT"),
        "rolcreaterole": ("CREATEROLE", "NOCREATEROLE"),
        "rolcreatedb": ("CREATEDB", "NOCREATEDB"),
        "rolreplication": ("REPLICATION", "NOREPLICATION"),
        "rolbypassrls": ("BYPASSRLS", "NOBYPASSRLS"),
    }
    defaults = {"rolinherit": "t"}  # CREATE ROLE's default; the others default to false
    for role, attributes in roles.items():
        if role == "payments_admin":  # the bootstrap superuser of initdb, not init-db.sh's
            assert set(attributes.values()) - {"-1", "none"} == {"t", "f"}
            assert attributes["rolsuper"] == "t" and attributes["rolpassword IS NULL"] == "f"
            continue
        said = created[role]
        for column, (yes, no) in words.items():
            value = "t" if yes in said else "f" if no in said else defaults.get(column, "f")
            assert attributes[column] == value, (role, column)
        limit = re.search(r"CONNECTION LIMIT (\d+)", " ".join(said))
        assert attributes["rolconnlimit"] == (limit[1] if limit else "-1"), role
        assert attributes["coalesce(rolvaliduntil::text, 'none')"] == "none"
        assert attributes["rolpassword IS NULL"] == ("t" if role == "payments_it" else "f")
