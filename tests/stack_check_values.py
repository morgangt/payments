"""Values of ``tools/stack_check.sh`` that tests run as they are: its SQL, probes and pins.

The live check needs whole Compose stacks; the tests run the same text against a cluster made
from the init scripts, or with stand-ins for psql, so neither side drifts from the other.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Final

STACK_CHECK: Final = Path(__file__).resolve().parents[1] / "tools" / "stack_check.sh"


def stack_check_value(name: str, script: Path = STACK_CHECK) -> str:
    """The value of ``readonly NAME=...`` in ``script``: a single-quoted one as is, a
    double-quoted one with its backslash escapes removed. Anything else is refused, as is a
    double-quoted value that would expand something: the test would not see what bash runs."""
    text = script.read_text(encoding="utf-8")
    single = re.search(rf"^readonly {name}='([^']*)'$", text, re.MULTILINE)
    if single is not None:
        return single.group(1)
    double = re.search(rf'^readonly {name}="((?:[^"\\]|\\.)*)"$', text, re.MULTILINE)
    if double is None:
        raise LookupError(f"no readonly {name} in {script}")
    if re.search(r"[$`]", re.sub(r"\\.", "", double.group(1))):
        raise ValueError(f"{name} expands a variable or a command")
    return re.sub(r'\\([$`"\\])', r"\1", double.group(1))
