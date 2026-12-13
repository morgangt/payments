from __future__ import annotations

import json
from pathlib import Path
from typing import Any

APPENDIX_B: dict[str, Any] = json.loads(
    (Path(__file__).parent / "appendix_b.json").read_text(encoding="utf-8")
)
