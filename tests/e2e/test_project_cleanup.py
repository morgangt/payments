"""OPS-10: ``down -v`` of a temporary check project (spec §8.3, last command).

A stand-in for the local demo (``compose.yaml``, project ``<run>-demo``, throwaway secrets in a
temporary directory through ``compose.e2e-demo.yaml``) holds a marker row in its database. A
temporary test project (``compose.test.yaml``, ``<run>-tmp``) is started and removed with
``down -v --remove-orphans``: nothing of it may remain, while the demo, its volume and data, the
session's own stack and any real ``payments``/``payments-qa`` volumes on this machine stay
exactly as they were. The real projects and the developer's ``.secrets/`` are only looked at or
not touched at all.
"""

from __future__ import annotations

import secrets
import shutil
from pathlib import Path

import pytest

from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

REAL_PROJECTS = ("payments", "payments-qa")


def _volumes(project: str) -> dict[str, str]:
    return e2e.volume_created(e2e.project_resources(project).volumes)


@pytest.mark.case("OPS-10")
def test_down_v_removes_the_test_project_and_spares_the_demo(
    stack: e2e.Stack, project: str, tmp_path: Path
) -> None:
    secrets_dir = e2e.throwaway_secrets(tmp_path / "secrets")
    demo = e2e.Compose(
        f"{project}-demo",
        files=(e2e.LOCAL_FILE, e2e.DEMO_OVERLAY),
        env={"E2E_SECRETS_DIR": str(secrets_dir)},
    )
    temporary = e2e.Compose(f"{project}-tmp", env=e2e.images(project))
    real_before = {name: _volumes(name) for name in REAL_PROJECTS}
    session_before = _volumes(stack.project)
    marker = secrets.token_hex(8)
    try:
        demo.up("postgres")
        demo.admin_sql(
            "CREATE TABLE public.e2e_marker (token text);"  # noqa: S608 - a hex token
            f" INSERT INTO public.e2e_marker VALUES ('{marker}');"
        )
        demo_before = _volumes(demo.project)
        temporary.up("postgres", "webhook-mock")
        created = e2e.project_resources(temporary.project)
        assert created.volumes and created.networks and created.containers

        temporary.down(volumes=True)

        assert e2e.project_resources(temporary.project).empty
        assert _volumes(demo.project) == demo_before
        assert demo.admin_sql("SELECT token FROM public.e2e_marker;").strip() == marker
        assert demo.states()["postgres"].health == "healthy"
        assert _volumes(stack.project) == session_before
        assert {name: _volumes(name) for name in REAL_PROJECTS} == real_before
    finally:
        try:
            e2e.remove_projects(temporary, demo)
        finally:
            shutil.rmtree(secrets_dir)
