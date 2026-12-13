"""OPS-08: a broken test migration on a clean stand stops it before the API and the worker
(spec §8.2: ``migrate`` must complete successfully before ``api`` and ``consumer`` start).

A fresh project ``<run>-broken`` from ``compose.test.yaml`` with this run's images gets, through
an overlay generated here, a copy of ``migrations/`` with one extra revision on top of the head:
it creates a table and then fails. The revision exists only in the test's temporary directory,
bind-mounted read-only into ``migrate``; ``migrations/`` and the images are never changed.

``up --wait api consumer`` must fail: ``migrate`` exits non-zero with the error in its log,
``api`` and ``consumer`` are never started, and the failed revision leaves nothing behind — its
transaction is rolled back (``transaction_per_migration``), so the schema stays at the real
head without the table it created. The project is removed with its volumes at the end.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory

from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

BROKEN_REVISION = "e2e_ops08_broken"
PARTIAL_TABLE = "app.e2e_ops08_partial"
MISSING_TABLE = "app.e2e_ops08_missing"
NEVER_STARTED = "0001-01-01T00:00:00Z"
BROKEN = '''"""OPS-08: a deliberately broken revision, written by the E2E test only."""

from alembic import op

revision = "{revision}"
down_revision = "{head}"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE TABLE {partial} (id int)")
    op.execute("SELECT * FROM {missing}")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS {partial}")
'''


def _head() -> str:
    script = ScriptDirectory(str(e2e.ROOT / "migrations"))
    (head,) = script.get_heads()
    return str(head)


def _broken_overlay(directory: Path, head: str) -> Path:
    """``migrations/`` plus the broken revision, and an overlay mounting it into ``migrate``."""
    migrations = directory / "migrations"
    shutil.copytree(
        e2e.ROOT / "migrations", migrations, ignore=shutil.ignore_patterns("__pycache__")
    )
    revision = BROKEN.format(
        revision=BROKEN_REVISION, head=head, partial=PARTIAL_TABLE, missing=MISSING_TABLE
    )
    (migrations / "versions" / f"{BROKEN_REVISION}.py").write_text(revision, encoding="utf-8")
    for path in [migrations, *migrations.rglob("*")]:
        path.chmod(0o755 if path.is_dir() else 0o644)  # readable for uid 10001
    overlay = directory / "compose.broken-migration.yaml"
    mount = {"type": "bind", "source": str(migrations), "target": "/app/migrations"}
    service = {"volumes": [mount | {"read_only": True}]}
    overlay.write_text(json.dumps({"services": {"migrate": service}}), encoding="utf-8")
    return overlay


@pytest.mark.case("OPS-08")
def test_a_broken_migration_on_a_clean_stand_keeps_api_and_worker_down(
    session: object, project: str, tmp_path: Path
) -> None:
    head = _head()
    overlay = _broken_overlay(tmp_path, head)
    broken = e2e.Compose(
        f"{project}-broken", files=(e2e.TEST_FILE, str(overlay)), env=e2e.images(project)
    )
    try:
        assert e2e.project_resources(broken.project).empty  # a clean stand
        with pytest.raises(e2e.StackError, match="migrate"):
            broken.up("api", e2e.WORKER)

        states = broken.states()
        assert states["migrate"].state == "exited", states["migrate"]
        assert states["migrate"].exit_code != 0
        logs = broken.run("logs", "--no-color", "migrate")
        assert MISSING_TABLE.split(".")[1] in logs.stdout + logs.stderr
        containers = broken.inspect()
        for service in ("api", e2e.WORKER):
            if service in containers:  # created by `up`, never started
                state = containers[service]["State"]
                assert (state["Status"], state["StartedAt"]) == ("created", NEVER_STARTED)

        version = broken.admin_sql("SELECT version_num FROM app.alembic_version;").split()
        assert version == [head]
        assert broken.admin_sql(f"SELECT to_regclass('{PARTIAL_TABLE}');").strip() == ""
    finally:
        e2e.remove_projects(broken)
