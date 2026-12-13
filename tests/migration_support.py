"""Offline view of the Alembic migrations: generated SQL parsed with the PostgreSQL parser.

``alembic upgrade --sql`` runs ``env.py`` in offline mode, so no database and no secrets are
needed. The SQL is parsed with pglast (libpg_query, the parser of PostgreSQL 17) and folded
into a small description of tables, constraints and indexes that tests compare with the spec.
"""

from __future__ import annotations

import io
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from alembic import command
from alembic.config import Config
from pglast import ast, parse_sql
from pglast.enums import A_Expr_Kind, BoolExprType, ConstrType, NullTestType
from pglast.stream import RawStream

ROOT = Path(__file__).resolve().parent.parent
ALEMBIC_INI = ROOT / "migrations" / "alembic.ini"

type Value = bool | int | Decimal | str | None


def alembic_config(buffer: io.StringIO | None = None) -> Config:
    return Config(str(ALEMBIC_INI), output_buffer=buffer)


def offline_upgrade_sql(target: str = "head") -> str:
    buffer = io.StringIO()
    command.upgrade(alembic_config(buffer), target, sql=True)
    return buffer.getvalue()


def offline_downgrade_sql(source: str, target: str = "base") -> str:
    buffer = io.StringIO()
    command.downgrade(alembic_config(buffer), f"{source}:{target}", sql=True)
    return buffer.getvalue()


def statements(sql: str) -> tuple[ast.Node, ...]:
    """Parse with the PostgreSQL grammar; a syntax error raises ``pglast.parser.ParseError``."""
    return tuple(raw.stmt for raw in parse_sql(sql) if raw.stmt is not None)


def deparse(node: ast.Node) -> str:
    """Canonical text of a parse tree: equal trees give equal strings, formatting aside."""
    return str(RawStream()(node))


def expression(sql: str) -> ast.Node:
    """Parse a bare SQL expression (as written in Appendix D)."""
    select = statements(f"SELECT {sql}")[0]
    assert isinstance(select, ast.SelectStmt)
    assert select.targetList is not None
    target = select.targetList[0]
    assert isinstance(target, ast.ResTarget)
    assert target.val is not None
    return target.val


def normalized(sql: str) -> str:
    return deparse(expression(sql))


@dataclass(frozen=True, slots=True)
class Column:
    type: str
    not_null: bool
    default: str | None


@dataclass(frozen=True, slots=True)
class Unique:
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ForeignKey:
    columns: tuple[str, ...]
    table: str
    ref_columns: tuple[str, ...]
    on_delete: str
    on_update: str


@dataclass(frozen=True, slots=True)
class Index:
    table: str
    columns: tuple[str, ...]
    unique: bool
    where: str | None


@dataclass(slots=True)
class Table:
    columns: dict[str, Column] = field(default_factory=dict)
    primary_key: tuple[str, tuple[str, ...]] | None = None
    uniques: dict[str, Unique] = field(default_factory=dict)
    foreign_keys: dict[str, ForeignKey] = field(default_factory=dict)
    checks: dict[str, ast.Node] = field(default_factory=dict)


@dataclass(slots=True)
class Schema:
    tables: dict[str, Table] = field(default_factory=dict)
    indexes: dict[str, Index] = field(default_factory=dict)


def _names(nodes: tuple[ast.Node, ...] | None) -> tuple[str, ...]:
    return tuple(
        node.sval for node in nodes or () if isinstance(node, ast.String) and node.sval is not None
    )


def _column(node: ast.ColumnDef) -> Column:
    assert node.typeName is not None
    not_null = False
    default: str | None = None
    for constraint in node.constraints or ():
        assert isinstance(constraint, ast.Constraint)
        if constraint.contype == ConstrType.CONSTR_NOTNULL:
            not_null = True
        elif constraint.contype == ConstrType.CONSTR_DEFAULT:
            assert constraint.raw_expr is not None
            default = deparse(constraint.raw_expr)
        else:
            raise AssertionError(f"unexpected inline constraint on {node.colname}")
    return Column(deparse(node.typeName), not_null, default)


def _constraint(table: Table, node: ast.Constraint) -> None:
    name = node.conname
    assert name, "every constraint must be named"
    match node.contype:
        case ConstrType.CONSTR_PRIMARY:
            assert table.primary_key is None
            table.primary_key = (name, _names(node.keys))
        case ConstrType.CONSTR_UNIQUE:
            table.uniques[name] = Unique(_names(node.keys))
        case ConstrType.CONSTR_FOREIGN:
            assert node.pktable is not None
            assert node.pktable.relname is not None
            table.foreign_keys[name] = ForeignKey(
                _names(node.fk_attrs),
                node.pktable.relname,
                _names(node.pk_attrs),
                str(node.fk_del_action),
                str(node.fk_upd_action),
            )
        case ConstrType.CONSTR_CHECK:
            assert name not in table.checks
            assert node.raw_expr is not None
            table.checks[name] = node.raw_expr
        case _:
            raise AssertionError(f"unexpected constraint type {node.contype!r}")


def _create_table(schema: Schema, node: ast.CreateStmt) -> None:
    assert node.relation is not None
    assert node.relation.relname is not None
    name = node.relation.relname
    assert name not in schema.tables
    table = schema.tables[name] = Table()
    for element in node.tableElts or ():
        if isinstance(element, ast.ColumnDef):
            assert element.colname is not None
            assert element.colname not in table.columns
            table.columns[element.colname] = _column(element)
        else:
            assert isinstance(element, ast.Constraint)
            _constraint(table, element)


def _create_index(schema: Schema, node: ast.IndexStmt) -> None:
    assert node.idxname is not None
    assert node.relation is not None
    assert node.relation.relname is not None
    assert node.idxname not in schema.indexes
    columns = tuple(
        param.name
        for param in node.indexParams or ()
        if isinstance(param, ast.IndexElem) and param.name is not None
    )
    assert len(columns) == len(node.indexParams or ()), "expression indexes are not expected"
    where = deparse(node.whereClause) if node.whereClause is not None else None
    schema.indexes[node.idxname] = Index(node.relation.relname, columns, bool(node.unique), where)


def build_schema(nodes: tuple[ast.Node, ...]) -> Schema:
    schema = Schema()
    for node in nodes:
        if isinstance(node, ast.CreateStmt):
            _create_table(schema, node)
        elif isinstance(node, ast.IndexStmt):
            _create_index(schema, node)
    return schema


def walk(node: object) -> Iterator[ast.Node]:
    """Every parse-tree node under ``node`` (inclusive)."""
    if isinstance(node, ast.Node):
        yield node
        for name in node:
            yield from walk(getattr(node, name))
    elif isinstance(node, tuple):
        for item in node:
            yield from walk(item)


def column_refs(node: ast.Node) -> frozenset[str]:
    return frozenset(
        ".".join(_names(ref.fields)) for ref in walk(node) if isinstance(ref, ast.ColumnRef)
    )


# --- a tiny evaluator of CHECK expressions -------------------------------------------------
# Enough of SQL for the state constraints of Appendix D: comparisons, IN, BETWEEN, IS [NOT]
# NULL, AND/OR/NOT with three-valued logic. Anything else is rejected, never guessed.

_COMPARE = {
    "=": lambda a, b: a == b,
    "<>": lambda a, b: a != b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
}


class Unsupported(Exception):
    """The evaluator does not know this construct."""


def _const(node: ast.A_Const) -> Value:
    if node.isnull:
        return None
    match node.val:
        case ast.Integer(ival=int() as value):
            return value
        case ast.Float(fval=str() as value):
            return Decimal(value)
        case ast.String(sval=str() as value):
            return value
        case ast.Boolean(boolval=bool() as value):
            return value
        case _:
            raise Unsupported(repr(node))


def _bool(node: ast.BoolExpr, row: Mapping[str, Value]) -> Value:
    values = [evaluate(arg, row) for arg in node.args or ()]
    if node.boolop == BoolExprType.NOT_EXPR:
        (value,) = values
        return None if value is None else not value
    if node.boolop == BoolExprType.AND_EXPR:
        if any(value is False for value in values):
            return False
        return None if any(value is None for value in values) else True
    if any(value is True for value in values):
        return True
    return None if any(value is None for value in values) else False


def _operator(node: ast.A_Expr, row: Mapping[str, Value]) -> Value:
    (operator,) = _names(node.name)
    left = evaluate(node.lexpr, row)
    if node.kind == A_Expr_Kind.AEXPR_OP and operator in _COMPARE:
        right = evaluate(node.rexpr, row)
        if left is None or right is None:
            return None
        return bool(_COMPARE[operator](left, right))
    if node.kind == A_Expr_Kind.AEXPR_IN and isinstance(node.rexpr, tuple):
        options = [evaluate(item, row) for item in node.rexpr]
        if None in options:
            raise Unsupported("NULL inside IN")
        if left is None:
            return None
        return (left in options) == (operator == "=")
    if node.kind == A_Expr_Kind.AEXPR_BETWEEN and isinstance(node.rexpr, tuple):
        low, high = (evaluate(item, row) for item in node.rexpr)
        if left is None or low is None or high is None:
            return None
        return bool(_COMPARE["<="](low, left) and _COMPARE["<="](left, high))
    raise Unsupported(deparse(node))


def evaluate(node: object, row: Mapping[str, Value]) -> Value:
    """SQL value of ``node`` for ``row``; a CHECK passes unless the result is ``False``."""
    match node:
        case ast.A_Const():
            return _const(node)
        case ast.ColumnRef():
            return row[".".join(_names(node.fields))]
        case ast.NullTest():
            is_null = evaluate(node.arg, row) is None
            return is_null if node.nulltesttype == NullTestType.IS_NULL else not is_null
        case ast.BoolExpr():
            return _bool(node, row)
        case ast.A_Expr():
            return _operator(node, row)
        case _:
            raise Unsupported(type(node).__name__)
