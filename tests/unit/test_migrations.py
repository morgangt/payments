"""Migration 0001 against the spec, without a database (§4.1, §4.2, §7.3, Appendix D).

The SQL comes from ``alembic upgrade head --sql`` and is parsed by the PostgreSQL 17 grammar
(pglast). The expected schema below is written from the spec by hand, independently of the
migration module. Applying the migration to a real PostgreSQL is the job of the integration
suite (DB-01…DB-06).
"""

from __future__ import annotations

import re
from decimal import Decimal

import pytest
from alembic.script import ScriptDirectory
from pglast import ast
from pglast.enums import A_Expr_Kind, DropBehavior, ObjectType, TransactionStmtKind
from pglast.parser import ParseError

from payments.domain.constants import (
    AMOUNT_MAX,
    AMOUNT_MIN,
    IDEMPOTENCY_KEY_PATTERN,
    MAX_ATTEMPTS,
    MAX_DESCRIPTION_CODE_POINTS,
    MAX_WEBHOOK_URL_LENGTH,
    Currency,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from tests.migration_support import (
    Column,
    ForeignKey,
    Index,
    Schema,
    Unique,
    alembic_config,
    build_schema,
    column_refs,
    deparse,
    normalized,
    offline_downgrade_sql,
    offline_upgrade_sql,
    statements,
    walk,
)

pytestmark = pytest.mark.unit

# --- expected schema, from the spec ---------------------------------------------------------

# Appendix D, copied verbatim (the multi-line ck_payload_ids joined into one line).
APPENDIX_D: dict[str, dict[str, str]] = {
    "payments": {
        "ck_amount": "amount >= 0.01 AND amount <= 999999999999.99",
        "ck_currency": "currency IN ('RUB','USD','EUR')",
        "ck_metadata_obj": "jsonb_typeof(metadata) = 'object'",
        "ck_status": "status IN ('pending','succeeded','failed')",
        "ck_failure_code": (
            "failure_code IS NULL OR failure_code IN ('declined','processing_exhausted')"
        ),
        "ck_failure_only_failed": "(status = 'failed') = (failure_code IS NOT NULL)",
        "ck_process_attempts": "process_attempts BETWEEN 0 AND 3",
        "ck_pending_attempts": "status <> 'pending' OR process_attempts <= 2",
        "ck_final_attempts": "status = 'pending' OR process_attempts >= 1",
        "ck_final_fields": (
            "(status = 'pending') = (processed_at IS NULL)"
            " AND (status = 'pending') = (event_id IS NULL)"
        ),
        "ck_webhook_status": (
            "webhook_status IN ('not_ready','scheduled','retry','delivered','dead_letter')"
        ),
        "ck_webhook_not_ready": "(status = 'pending') = (webhook_status = 'not_ready')",
        "ck_webhook_attempts": "webhook_attempts BETWEEN 0 AND 3",
        "ck_webhook_scheduled": "webhook_status <> 'scheduled' OR webhook_attempts = 0",
        "ck_webhook_retry": "webhook_status <> 'retry' OR webhook_attempts IN (1,2)",
        "ck_webhook_dead": "webhook_status <> 'dead_letter' OR webhook_attempts = 3",
        "ck_webhook_delivered": (
            "webhook_status <> 'delivered' OR webhook_attempts BETWEEN 1 AND 3"
        ),
        "ck_next_attempt": (
            "(webhook_status IN ('scheduled','retry')) = (next_attempt_at IS NOT NULL)"
        ),
        "ck_delivered_at": "(webhook_status = 'delivered') = (delivered_at IS NOT NULL)",
        "ck_idempotency_key": "idempotency_key ~ '^[A-Za-z0-9._:-]{1,128}$'",
        "ck_request_hash": "octet_length(request_hash) = 32",
    },
    "outbox": {
        "ck_kind": "kind IN ('payment.process','webhook.send','payment.dead','webhook.dead')",
        "ck_attempt": "attempt BETWEEN 1 AND 3",
        "ck_dead_attempt": "kind NOT LIKE '%.dead' OR attempt = 3",
        "ck_lease_pair": "(lease_token IS NULL) = (lease_until IS NULL)",
        "ck_publish_attempts": "publish_attempts >= 0",
        "ck_publish_after": "publish_after >= available_at",
        "ck_payload_obj": "jsonb_typeof(payload) = 'object'",
        "ck_payload_ids": (
            "(payload->>'message_id')::uuid = id AND (payload->>'payment_id')::uuid = payment_id"
            " AND payload->>'kind' = kind AND (payload->>'attempt')::int = attempt"
        ),
    },
}

TS = "timestamp with time zone"
NOT_NULL, NULLABLE = True, False

# §4.1 / §4.2: column -> (type as PostgreSQL prints it, NOT NULL, DEFAULT as SQL or None).
COLUMNS: dict[str, dict[str, tuple[str, bool, str | None]]] = {
    "payments": {
        "id": ("uuid", NOT_NULL, None),
        "idempotency_key": ("varchar(128)", NOT_NULL, None),
        "request_hash": ("bytea", NOT_NULL, None),
        "amount": ("numeric(14, 2)", NOT_NULL, None),
        "currency": ("varchar(3)", NOT_NULL, None),
        "description": ("varchar(500)", NOT_NULL, "''"),
        "metadata": ("jsonb", NOT_NULL, "'{}'::jsonb"),
        "webhook_url": ("varchar(2048)", NOT_NULL, None),
        "status": ("text", NOT_NULL, None),
        "simulate_decline": ("boolean", NOT_NULL, None),
        "process_attempts": ("smallint", NOT_NULL, None),
        "failure_code": ("text", NULLABLE, None),
        "created_at": (TS, NOT_NULL, None),
        "updated_at": (TS, NOT_NULL, None),
        "processed_at": (TS, NULLABLE, None),
        "event_id": ("uuid", NULLABLE, None),
        "webhook_status": ("text", NOT_NULL, None),
        "webhook_attempts": ("smallint", NOT_NULL, None),
        "next_attempt_at": (TS, NULLABLE, None),
        "delivered_at": (TS, NULLABLE, None),
        "last_webhook_error": ("varchar(64)", NULLABLE, None),
    },
    "outbox": {
        "id": ("uuid", NOT_NULL, None),
        "payment_id": ("uuid", NOT_NULL, None),
        "kind": ("text", NOT_NULL, None),
        "attempt": ("smallint", NOT_NULL, None),
        "payload": ("jsonb", NOT_NULL, None),
        "request_id": ("uuid", NOT_NULL, None),
        "created_at": (TS, NOT_NULL, None),
        "available_at": (TS, NOT_NULL, None),
        "lease_token": ("uuid", NULLABLE, None),
        "lease_until": (TS, NULLABLE, None),
        "publish_attempts": ("integer", NOT_NULL, None),
        "publish_after": (TS, NOT_NULL, None),
        "last_publish_error": ("varchar(64)", NULLABLE, None),
        "published_at": (TS, NULLABLE, None),
        "handled_at": (TS, NULLABLE, None),
    },
}

PRIMARY_KEYS = {"payments": ("pk_payments", ("id",)), "outbox": ("pk_outbox", ("id",))}
UNIQUES = {
    "payments": {
        "uq_payments_idempotency_key": Unique(("idempotency_key",)),
        "uq_payments_event_id": Unique(("event_id",)),
    },
    "outbox": {"uq_outbox_payment_kind_attempt": Unique(("payment_id", "kind", "attempt"))},
}
# ON DELETE RESTRICT ('r'); ON UPDATE is left at NO ACTION ('a'): ids never change.
FOREIGN_KEYS = {
    "payments": {},
    "outbox": {"fk_outbox_payment_id": ForeignKey(("payment_id",), "payments", ("id",), "r", "a")},
}
INDEXES = {
    "uq_outbox_payment_dead": Index(
        "outbox", ("payment_id", "kind"), unique=True, where="kind LIKE '%.dead'"
    ),
    "ix_outbox_unpublished": Index(
        "outbox",
        ("publish_after", "available_at", "id"),
        unique=False,
        where="published_at IS NULL AND handled_at IS NULL",
    ),
}

APP_TABLES = ("payments", "outbox")
PG_MAX_IDENTIFIER = 63


@pytest.fixture(scope="module")
def upgrade_sql() -> str:
    return offline_upgrade_sql()


@pytest.fixture(scope="module")
def upgrade(upgrade_sql: str) -> tuple[ast.Node, ...]:
    return statements(upgrade_sql)


@pytest.fixture(scope="module")
def schema(upgrade: tuple[ast.Node, ...]) -> Schema:
    return build_schema(upgrade)


@pytest.fixture(scope="module")
def downgrade_sql() -> str:
    return offline_downgrade_sql("0001")


@pytest.fixture(scope="module")
def downgrade(downgrade_sql: str) -> tuple[ast.Node, ...]:
    return statements(downgrade_sql)


def _in_list(node: ast.Node) -> set[object]:
    """Constants of the only ``col IN (...)`` inside ``node``."""
    (in_expr,) = (
        item
        for item in walk(node)
        if isinstance(item, ast.A_Expr) and item.kind == A_Expr_Kind.AEXPR_IN
    )
    assert isinstance(in_expr.rexpr, tuple)
    values: set[object] = set()
    for const in in_expr.rexpr:
        assert isinstance(const, ast.A_Const)
        match const.val:
            case ast.String(sval=text):
                values.add(text)
            case ast.Integer(ival=number):
                values.add(number)
    return values


def _constants(node: ast.Node) -> list[str]:
    return [
        deparse(item).strip("'")
        for item in walk(node)
        if isinstance(item, ast.A_Const) and item.val is not None
    ]


# --- revision graph -------------------------------------------------------------------------


def test_single_head_and_single_root() -> None:
    script = ScriptDirectory.from_config(alembic_config())
    assert script.get_heads() == ["0001"]
    assert script.get_bases() == ["0001"]
    revision = script.get_revision("0001")
    assert revision is not None
    assert revision.down_revision is None
    assert revision.branch_labels == set()
    assert [rev.revision for rev in script.walk_revisions()] == ["0001"]


# --- the generated SQL is PostgreSQL --------------------------------------------------------


def test_upgrade_sql_parses_as_postgresql(upgrade: tuple[ast.Node, ...]) -> None:
    kinds = [type(node).__name__ for node in upgrade]
    assert kinds == [
        "TransactionStmt",
        "CreateStmt",  # alembic_version
        "CreateStmt",
        "CreateStmt",
        "IndexStmt",
        "IndexStmt",
        "InsertStmt",
        "TransactionStmt",
    ]
    begin, commit = upgrade[0], upgrade[-1]
    assert isinstance(begin, ast.TransactionStmt)
    assert isinstance(commit, ast.TransactionStmt)
    assert begin.kind == TransactionStmtKind.TRANS_STMT_BEGIN
    assert commit.kind == TransactionStmtKind.TRANS_STMT_COMMIT


def test_parser_is_not_lenient(upgrade_sql: str) -> None:
    """The syntax check above means something: a broken statement is rejected."""
    broken = upgrade_sql.replace("CHECK (amount >= 0.01", "CHECK (amount >=", 1)
    assert broken != upgrade_sql
    with pytest.raises(ParseError):
        statements(broken)
    with pytest.raises(ParseError):
        statements(upgrade_sql.replace("CREATE UNIQUE INDEX", "CREATE UNIQUE INDX", 1))


def test_sql_is_rendered_without_driver_escaping(upgrade_sql: str) -> None:
    # A pyformat driver would print LIKE '%%.dead'; offline SQL must equal what runs online.
    assert "%%" not in upgrade_sql
    assert upgrade_sql.count("'%.dead'") == 2


def test_version_row_is_written_inside_the_transaction(upgrade: tuple[ast.Node, ...]) -> None:
    insert = upgrade[-2]
    assert isinstance(insert, ast.InsertStmt)
    assert insert.relation is not None
    assert insert.relation.relname == "alembic_version"
    assert "'0001'" in deparse(insert)


# --- tables and columns ---------------------------------------------------------------------


def test_exactly_two_application_tables(schema: Schema) -> None:
    assert set(schema.tables) == {"alembic_version", *APP_TABLES}
    version = schema.tables["alembic_version"]
    assert version.columns == {"version_num": Column("varchar(32)", True, None)}
    assert version.primary_key == ("alembic_version_pkc", ("version_num",))


@pytest.mark.parametrize("table", APP_TABLES)
def test_columns_types_nullability_and_defaults(schema: Schema, table: str) -> None:
    expected = {
        name: Column(type_, not_null, normalized(default) if default is not None else None)
        for name, (type_, not_null, default) in COLUMNS[table].items()
    }
    actual = schema.tables[table].columns
    assert set(actual) == set(expected), "missing or extra columns"
    for name, column in expected.items():
        assert actual[name] == column, name


def test_no_column_is_generated_by_the_database_except_spec_defaults(schema: Schema) -> None:
    # §2.2: ids are UUIDv7 from the application, timestamps come from now() in the statement.
    defaults = {
        (table, name): column.default
        for table in APP_TABLES
        for name, column in schema.tables[table].columns.items()
        if column.default is not None
    }
    assert set(defaults) == {("payments", "description"), ("payments", "metadata")}


@pytest.mark.parametrize("table", APP_TABLES)
def test_keys(schema: Schema, table: str) -> None:
    assert schema.tables[table].primary_key == PRIMARY_KEYS[table]
    assert schema.tables[table].uniques == UNIQUES[table]
    assert schema.tables[table].foreign_keys == FOREIGN_KEYS[table]


def test_indexes(schema: Schema) -> None:
    actual = schema.indexes
    assert set(actual) == set(INDEXES)
    for name, index in INDEXES.items():
        where = normalized(index.where) if index.where is not None else None
        assert actual[name] == Index(index.table, index.columns, index.unique, where), name


def test_history_by_payment_id_is_served_by_the_unique_index(schema: Schema) -> None:
    """§4.2: no separate FK index; payment_id leads the composite unique key."""
    (unique,) = schema.tables["outbox"].uniques.values()
    assert unique.columns[0] == "payment_id"
    fk = schema.tables["outbox"].foreign_keys["fk_outbox_payment_id"]
    assert unique.columns[: len(fk.columns)] == fk.columns


# --- CHECK constraints, row by row ----------------------------------------------------------


@pytest.mark.parametrize("table", APP_TABLES)
def test_check_names_match_appendix_d(schema: Schema, table: str) -> None:
    assert set(schema.tables[table].checks) == set(APPENDIX_D[table])


@pytest.mark.parametrize(
    ("table", "name"), [(table, name) for table, checks in APPENDIX_D.items() for name in checks]
)
def test_check_expression_matches_appendix_d(schema: Schema, table: str, name: str) -> None:
    assert deparse(schema.tables[table].checks[name]) == normalized(APPENDIX_D[table][name])


@pytest.mark.parametrize(
    ("table", "name"), [(table, name) for table, checks in APPENDIX_D.items() for name in checks]
)
def test_check_references_only_own_columns(schema: Schema, table: str, name: str) -> None:
    refs = column_refs(schema.tables[table].checks[name])
    assert refs
    assert refs <= set(COLUMNS[table])


def test_comparison_is_structural_not_textual() -> None:
    """Different spelling, same tree; different tree, different text."""
    assert normalized("(payload->>'attempt')::int = attempt") == normalized(
        "CAST(payload ->> 'attempt' AS integer)  =  attempt"
    )
    assert normalized("a = 1 OR b = 2 AND c = 3") != normalized("(a = 1 OR b = 2) AND c = 3")
    assert normalized("x BETWEEN 1 AND 3") != normalized("x BETWEEN 0 AND 3")


# --- the schema agrees with the domain ------------------------------------------------------


@pytest.mark.parametrize(
    ("table", "name", "values"),
    [
        ("payments", "ck_currency", {item.value for item in Currency}),
        ("payments", "ck_status", {item.value for item in PaymentStatus}),
        ("payments", "ck_failure_code", {item.value for item in FailureCode}),
        ("payments", "ck_webhook_status", {item.value for item in WebhookStatus}),
        ("outbox", "ck_kind", {item.value for item in TaskKind}),
    ],
)
def test_enumerations_match_domain(schema: Schema, table: str, name: str, values: set[str]) -> None:
    assert _in_list(schema.tables[table].checks[name]) == values


def test_dead_kinds_are_exactly_the_like_pattern() -> None:
    dead = {kind.value for kind in TaskKind if kind.value.endswith(".dead")}
    assert dead == {TaskKind.PAYMENT_DEAD.value, TaskKind.WEBHOOK_DEAD.value}


def test_limits_match_domain(schema: Schema) -> None:
    payments = schema.tables["payments"]
    assert [Decimal(value) for value in _constants(payments.checks["ck_amount"])] == [
        AMOUNT_MIN,
        AMOUNT_MAX,
    ]
    assert _constants(payments.checks["ck_process_attempts"]) == ["0", str(MAX_ATTEMPTS)]
    assert _constants(payments.checks["ck_webhook_attempts"]) == ["0", str(MAX_ATTEMPTS)]
    assert _constants(payments.checks["ck_webhook_dead"]) == ["dead_letter", str(MAX_ATTEMPTS)]
    outbox = schema.tables["outbox"]
    assert _constants(outbox.checks["ck_attempt"]) == ["1", str(MAX_ATTEMPTS)]
    assert _constants(outbox.checks["ck_dead_attempt"]) == ["%.dead", str(MAX_ATTEMPTS)]
    # The same key alphabet and length as the API, anchored on both ends in the database.
    (pattern,) = _constants(payments.checks["ck_idempotency_key"])
    assert pattern == f"^{IDEMPOTENCY_KEY_PATTERN.pattern}$"
    assert payments.columns["description"].type == f"varchar({MAX_DESCRIPTION_CODE_POINTS})"
    assert payments.columns["webhook_url"].type == f"varchar({MAX_WEBHOOK_URL_LENGTH})"
    key_length = re.search(r"\{1,(\d+)\}", IDEMPOTENCY_KEY_PATTERN.pattern)
    assert key_length is not None
    assert payments.columns["idempotency_key"].type == f"varchar({key_length.group(1)})"


# --- names ----------------------------------------------------------------------------------


def _all_names(schema: Schema) -> list[str]:
    names = list(schema.indexes)
    for table in APP_TABLES:
        spec = schema.tables[table]
        assert spec.primary_key is not None
        names += [spec.primary_key[0], *spec.uniques, *spec.foreign_keys, *spec.checks]
    return names


def test_identifiers_fit_postgres_limit(schema: Schema) -> None:
    for name in [*_all_names(schema), *APP_TABLES]:
        assert len(name) <= PG_MAX_IDENTIFIER, name
        assert re.fullmatch(r"[a-z_][a-z0-9_]*", name), name


def test_index_backed_names_are_unique_in_the_schema(schema: Schema) -> None:
    # Primary keys, unique constraints and indexes share the namespace of relations.
    names = list(schema.indexes) + list(APP_TABLES)
    for table in APP_TABLES:
        spec = schema.tables[table]
        assert spec.primary_key is not None
        names += [spec.primary_key[0], *spec.uniques]
    assert len(names) == len(set(names))


# --- security (§7.3, §8.1, I9) --------------------------------------------------------------

_UPGRADE_KINDS = {ast.TransactionStmt, ast.CreateStmt, ast.IndexStmt, ast.InsertStmt}
_DOWNGRADE_KINDS = {ast.TransactionStmt, ast.DropStmt, ast.DeleteStmt}


def test_upgrade_contains_only_tables_and_indexes(upgrade: tuple[ast.Node, ...]) -> None:
    """No grants, roles, ownership, functions, triggers, DO blocks, extensions or SET.

    Privileges come from the init script's default privileges; NOTIFY is sent by the
    application after COMMIT; §2.2 forbids triggers.
    """
    assert {type(node) for node in upgrade} <= _UPGRADE_KINDS


def test_downgrade_contains_only_drops(downgrade: tuple[ast.Node, ...]) -> None:
    assert {type(node) for node in downgrade} <= _DOWNGRADE_KINDS


@pytest.mark.parametrize("which", ["upgrade", "downgrade"])
def test_no_grant_to_public_no_delete_no_superuser(
    which: str, request: pytest.FixtureRequest
) -> None:
    nodes: tuple[ast.Node, ...] = request.getfixturevalue(which)
    sql: str = request.getfixturevalue(f"{which}_sql")
    for node in walk(nodes):
        assert not isinstance(
            node,
            ast.GrantStmt
            | ast.GrantRoleStmt
            | ast.AlterDefaultPrivilegesStmt
            | ast.CreateRoleStmt
            | ast.AlterRoleStmt
            | ast.AlterRoleSetStmt
            | ast.AlterOwnerStmt
            | ast.CreateFunctionStmt
            | ast.CreateTrigStmt
            | ast.DoStmt
            | ast.NotifyStmt
            | ast.VariableSetStmt,
        ), type(node).__name__
        if isinstance(node, ast.RoleSpec):
            pytest.fail("a role is referenced")
    words = set(re.findall(r"[a-z_]+", sql.lower()))
    assert words.isdisjoint({"grant", "public", "superuser", "owner", "security", "definer"})


def test_upgrade_deletes_nothing(upgrade: tuple[ast.Node, ...], upgrade_sql: str) -> None:
    assert not any(isinstance(node, ast.DeleteStmt | ast.DropStmt) for node in upgrade)
    assert "delete" not in upgrade_sql.lower().replace("on delete restrict", "")


def test_objects_live_in_one_schema(
    upgrade: tuple[ast.Node, ...], downgrade: tuple[ast.Node, ...]
) -> None:
    """Unqualified names: the schema is the migrator's own, chosen by the init script."""
    relations = [node for node in walk((*upgrade, *downgrade)) if isinstance(node, ast.RangeVar)]
    assert relations
    assert all(relation.schemaname is None for relation in relations)


# --- downgrade ------------------------------------------------------------------------------


def _created(upgrade: tuple[ast.Node, ...]) -> list[tuple[str, str]]:
    created: list[tuple[str, str]] = []
    for node in upgrade:
        if isinstance(node, ast.CreateStmt) and node.relation is not None:
            created.append(("table", str(node.relation.relname)))
        elif isinstance(node, ast.IndexStmt):
            created.append(("index", str(node.idxname)))
    return created


def _dropped(downgrade: tuple[ast.Node, ...]) -> list[tuple[str, str]]:
    dropped: list[tuple[str, str]] = []
    kinds = {ObjectType.OBJECT_TABLE: "table", ObjectType.OBJECT_INDEX: "index"}
    for node in downgrade:
        if isinstance(node, ast.DropStmt):
            assert node.behavior == DropBehavior.DROP_RESTRICT, "no CASCADE in downgrade"
            assert not node.missing_ok, "no IF EXISTS: a missing object is an error"
            for objects in node.objects or ():
                assert isinstance(objects, tuple)
                (name,) = (part.sval for part in objects if isinstance(part, ast.String))
                assert name is not None
                assert node.removeType is not None
                dropped.append((kinds[ObjectType(node.removeType)], name))
    return dropped


def test_downgrade_drops_everything_in_reverse_order(
    upgrade: tuple[ast.Node, ...], downgrade: tuple[ast.Node, ...]
) -> None:
    created = [item for item in _created(upgrade) if item != ("table", "alembic_version")]
    assert _dropped(downgrade) == created[::-1]


def test_downgrade_is_one_transaction_and_clears_the_version(
    downgrade: tuple[ast.Node, ...],
) -> None:
    begin, *body, commit = downgrade
    assert isinstance(begin, ast.TransactionStmt)
    assert isinstance(commit, ast.TransactionStmt)
    assert begin.kind == TransactionStmtKind.TRANS_STMT_BEGIN
    assert commit.kind == TransactionStmtKind.TRANS_STMT_COMMIT
    delete = body[-1]
    assert isinstance(delete, ast.DeleteStmt)
    assert delete.relation is not None
    assert delete.relation.relname == "alembic_version"
    assert "'0001'" in deparse(delete)
