"""tests/stack_check_values.py reads values of tools/stack_check.sh as bash would, or not at all.

A value it returns must be byte for byte what bash assigns; one it cannot be sure of (an
expansion, a quoting it does not parse) is an error, never a guess.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

from tests.stack_check_values import STACK_CHECK, stack_check_value

pytestmark = pytest.mark.unit


def _bash_value(statement: str, name: str) -> str:
    """What bash assigns to ``name`` with ``statement``."""
    result = subprocess.run(
        ["bash", "-c", f'{statement}\nprintf "%s" "${name}"'],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return result.stdout


def _script(tmp_path: Path, text: str) -> Path:
    script = tmp_path / "stack_check.sh"
    script.write_text(text, encoding="utf-8")
    return script


ACCEPTED = [
    "readonly V='plain'",
    "readonly V=''",
    "readonly V='with \"double\" quotes, $dollar, `ticks` and \\backslash'",
    "readonly V='two\nlines'",
    'readonly V="plain"',
    'readonly V=""',
    'readonly V="an escaped \\$dollar, \\"quote\\", \\`tick\\` and \\\\backslash"',
    'readonly V="kept as is: \\n \\t \\x and a lone \\ before a space"',
    "readonly V=\"single 'quotes' inside\"",
    'readonly V="two\nlines"',
]


@pytest.mark.parametrize("statement", ACCEPTED)
def test_an_accepted_value_is_what_bash_assigns(tmp_path: Path, statement: str) -> None:
    script = _script(tmp_path, f"#!/bin/bash\n{statement}\nreadonly W=other\n")
    assert stack_check_value("V", script) == _bash_value(statement, "V")


def test_every_value_of_stack_check_it_accepts_is_what_bash_assigns() -> None:
    text = STACK_CHECK.read_text(encoding="utf-8")
    accepted = 0
    for name in re.findall(r"^readonly (\w+)=", text, re.MULTILINE):
        try:
            value = stack_check_value(name)
        except LookupError, ValueError:
            continue  # refused: no test uses it
        statement = re.search(
            rf"""^readonly {name}=('[^']*'|"(?:[^"\\]|\\.)*")$""", text, re.MULTILINE
        )
        assert statement is not None, name
        assert value == _bash_value(statement[0], name), name
        accepted += 1
    assert accepted >= 15  # the SQL, the probes and the pins


REFUSED_AS_UNKNOWN = [
    "readonly V=unquoted",
    "readonly V=$'ansi c'",
    "readonly V='a'\"b\"",  # concatenated
    "readonly V='a' # a comment after the value",
    "readonly V=\"a\"'b'",
    'readonly V="continued \\\nline"',  # a backslash-newline, which bash drops
    "readonly VALUE='another name'",
    "readonly  V='two spaces'",
    "declare -r V='another keyword'",
    "  readonly V='indented'",
    "readonly V='unterminated",
]


@pytest.mark.parametrize("statement", REFUSED_AS_UNKNOWN)
def test_a_value_it_does_not_parse_is_not_found(tmp_path: Path, statement: str) -> None:
    script = _script(tmp_path, f"#!/bin/bash\n{statement}\n")
    with pytest.raises(LookupError, match=f"no readonly V in {re.escape(str(script))}"):
        stack_check_value("V", script)


REFUSED_AS_EXPANDING = [
    'readonly V="$HOME"',
    'readonly V="${HOME:-x}"',
    'readonly V="$(id -u)"',
    'readonly V="`id -u`"',
    'readonly V="$((1 + 1))"',
    'readonly V="an escaped \\$ and then $HOME"',
    'readonly V="\\\\$HOME"',  # an escaped backslash, then a real expansion
]


@pytest.mark.parametrize("statement", REFUSED_AS_EXPANDING)
def test_a_double_quoted_value_that_expands_is_refused(tmp_path: Path, statement: str) -> None:
    script = _script(tmp_path, f"#!/bin/bash\n{statement}\n")
    with pytest.raises(ValueError, match="V expands a variable or a command"):
        stack_check_value("V", script)


def test_stack_check_itself_has_values_of_both_kinds_refused() -> None:
    with pytest.raises(ValueError, match="PROJECT expands"):
        stack_check_value("PROJECT")
    with pytest.raises(LookupError):
        stack_check_value("APP_USER")  # unquoted
    with pytest.raises(LookupError):
        stack_check_value("NO_SUCH_VALUE")
