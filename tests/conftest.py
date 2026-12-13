from __future__ import annotations

import os
from pathlib import Path

_ARTIFACTS = Path(os.environ.get("ARTIFACTS_DIR", "artifacts"))
os.environ.setdefault("HYPOTHESIS_STORAGE_DIRECTORY", str(_ARTIFACTS / "hypothesis"))

from hypothesis import HealthCheck, settings  # noqa: E402
from hypothesis.database import DirectoryBasedExampleDatabase  # noqa: E402

pytest_plugins = ["tests.plugins.cases"]

_HYPOTHESIS_DB = DirectoryBasedExampleDatabase(_ARTIFACTS / "hypothesis" / "examples")

# Every property runs at least 100 examples (test plan §9.2); the database lives in artifacts/.
settings.register_profile(
    "default",
    max_examples=200,
    deadline=None,
    database=_HYPOTHESIS_DB,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.register_profile("ci", max_examples=300, deadline=None, derandomize=True)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))
