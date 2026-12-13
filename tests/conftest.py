from __future__ import annotations

import os
import sys
from pathlib import Path

# The webhook mock is a separate top-level package (mock/webhook_mock), not part of payments.
_MOCK_ROOT = str(Path(__file__).resolve().parent.parent / "mock")
if _MOCK_ROOT not in sys.path:
    sys.path.append(_MOCK_ROOT)

_ARTIFACTS = Path(os.environ.get("ARTIFACTS_DIR", "artifacts"))
os.environ.setdefault("HYPOTHESIS_STORAGE_DIRECTORY", str(_ARTIFACTS / "hypothesis"))

from hypothesis import HealthCheck, settings  # noqa: E402
from hypothesis.database import DirectoryBasedExampleDatabase  # noqa: E402

pytest_plugins = [
    "tests.plugins.cases",
    "tests.plugins.levels",
    "tests.plugins.logguard",
    "tests.plugins.noskip",
]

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
