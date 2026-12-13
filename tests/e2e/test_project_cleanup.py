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
DEMO_OVERLAY = "tests/e2e/compose.e2e-demo.yaml"
LOCAL_SECRETS = (
    "api_key",
    "webhook_key",
    "db_admin_password",
    "db_migrator_password",
    "db_api_password",
    "db_worker_password",
    "amqp_password",
)


def _volumes(project: str) -> dict[str, str]:
    return e2e.volume_created(e2e.project_resources(project).volumes)


def _throwaway_secrets(directory: Path) -> Path:
    """64 hex characters per file, like bootstrap. The directory stays private to the host user
    (0700); the files are world-readable so that uid 10001 can read its bind-mounted copy."""
    directory.mkdir(mode=0o700)
    for name in LOCAL_SECRETS:
        path = directory / name
        path.write_text(secrets.token_hex(32), encoding="ascii")
        path.chmod(0o644)
    return directory


def _remove(*composes: e2e.Compose) -> None:
    """``down -v`` every project, then fail if anything of one of them is left."""
    errors: list[str] = []
    for compose in composes:
        try:
            compose.down(volumes=True)
        except e2e.CommandFailed as exc:
            errors.append(str(exc))
        left = e2e.project_resources(compose.project)
        if not left.empty:
            errors.append(f"{compose.project}: {left}")
    assert not errors, "\n".join(errors)


@pytest.mark.case("OPS-10")
def test_down_v_removes_the_test_project_and_spares_the_demo(
    stack: e2e.Stack, project: str, tmp_path: Path
) -> None:
    secrets_dir = _throwaway_secrets(tmp_path / "secrets")
    demo = e2e.Compose(
        f"{project}-demo",
        files=(e2e.LOCAL_FILE, DEMO_OVERLAY),
        env={"E2E_SECRETS_DIR": str(secrets_dir)},
    )
    temporary = e2e.Compose(f"{project}-tmp", env={"E2E_IMAGE_TAG": project})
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
            _remove(temporary, demo)
        finally:
            shutil.rmtree(secrets_dir)
