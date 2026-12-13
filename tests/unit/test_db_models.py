"""The Core tables used by queries describe exactly what migration 0001 creates."""

from __future__ import annotations

import pytest
from alembic.script import ScriptDirectory
from sqlalchemy.dialects import postgresql

from payments.db import models
from tests.migration_support import alembic_config, build_schema, offline_upgrade_sql, statements

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def migrated() -> dict[str, dict[str, tuple[str, bool]]]:
    schema = build_schema(statements(offline_upgrade_sql()))
    return {
        name: {column: (c.type, c.not_null) for column, c in table.columns.items()}
        for name, table in schema.tables.items()
    }


@pytest.mark.parametrize("table", sorted(models.metadata.tables))
def test_columns_types_and_nullability_match_the_migration(
    migrated: dict[str, dict[str, tuple[str, bool]]], table: str
) -> None:
    dialect = postgresql.dialect()  # type: ignore[no-untyped-call]
    described = {
        column.name: (column.type.compile(dialect=dialect).lower(), not column.nullable)
        for column in models.metadata.tables[table].columns
    }
    assert described == migrated[table]


def test_every_migrated_table_is_described(
    migrated: dict[str, dict[str, tuple[str, bool]]],
) -> None:
    assert set(models.metadata.tables) == set(migrated)


def test_schema_revision_is_the_single_head() -> None:
    heads = ScriptDirectory.from_config(alembic_config()).get_heads()
    assert heads == [models.SCHEMA_REVISION]
