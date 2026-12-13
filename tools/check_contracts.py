"""Static contract checks run by ``qa check`` (spec §8.3; plan task 1.8; test plan QA-01, QA-02).

* ``contracts/openapi.yaml`` is a valid OpenAPI 3.1 document;
* every ``contracts/messages/*.json`` is a valid JSON Schema 2020-12 document that declares
  that dialect, carries a non-empty ``examples`` list, and accepts every one of its examples
  (formats asserted).

Whether the application and the envelope models agree with these files is a ``qa unit``
matter (``tests/contract``); this tool only proves that the frozen files are well formed, so it
needs neither the application nor a database. Exit code 0 when everything is valid, 1
otherwise; each problem is one line naming the file.

Usage::

    python tools/check_contracts.py [--contracts contracts]
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Final

import yaml
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]
from jsonschema.exceptions import SchemaError  # type: ignore[import-untyped]
from openapi_spec_validator import validate
from openapi_spec_validator.validation.exceptions import OpenAPIValidationError

DIALECT: Final = "https://json-schema.org/draft/2020-12/schema"
_MAX_DETAIL: Final = 200


def _short(message: str) -> str:
    line = message.splitlines()[0] if message else ""
    return line if len(line) <= _MAX_DETAIL else line[: _MAX_DETAIL - 3] + "..."


def check_openapi(path: Path) -> list[str]:
    """Problems of an OpenAPI 3.1 document; an empty list means it is valid."""
    try:
        document: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        return [f"{path}: cannot read YAML ({exc.__class__.__name__})"]
    if not isinstance(document, dict) or not str(document.get("openapi", "")).startswith("3.1."):
        return [f"{path}: not an OpenAPI 3.1 document"]
    try:
        validate(document)
    except OpenAPIValidationError as exc:
        return [f"{path}: invalid OpenAPI: {_short(str(exc))}"]
    return []


def check_message_schema(path: Path) -> list[str]:
    """Problems of one message schema and its examples; an empty list means it is valid."""
    try:
        schema: Any = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        return [f"{path}: cannot read JSON ({exc.__class__.__name__})"]
    if not isinstance(schema, dict):
        return [f"{path}: a schema must be a JSON object"]
    if schema.get("$schema") != DIALECT:
        return [f"{path}: '$schema' must be {DIALECT}"]
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        return [f"{path}: invalid JSON Schema: {_short(exc.message)}"]
    examples = schema.get("examples")
    if not isinstance(examples, list) or not examples:
        return [f"{path}: 'examples' must be a non-empty list"]
    validator = Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)
    problems: list[str] = []
    for index, example in enumerate(examples):
        error = next(iter(validator.iter_errors(example)), None)
        if error is not None:
            where = "/".join(str(part) for part in error.absolute_path) or "(root)"
            problems.append(
                f"{path}: example #{index} is invalid at {where}: {_short(error.message)}"
            )
    return problems


def check_contracts(directory: Path) -> tuple[list[str], int]:
    """All problems under ``directory`` and the number of message schemas checked."""
    problems = check_openapi(directory / "openapi.yaml")
    schemas = sorted((directory / "messages").glob("*.json"))
    if not schemas:
        problems.append(f"{directory / 'messages'}: no message schemas")
    for path in schemas:
        problems.extend(check_message_schema(path))
    return problems, len(schemas)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate contracts/ statically.")
    parser.add_argument("--contracts", type=Path, default=Path("contracts"))
    args = parser.parse_args(argv)
    problems, count = check_contracts(args.contracts)
    for problem in problems:
        print(f"contracts: {problem}")
    verdict = "FAILED" if problems else "OK"
    print(f"contracts: {verdict} (openapi.yaml, {count} message schemas)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
