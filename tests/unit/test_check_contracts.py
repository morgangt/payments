from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools import check_contracts
from tools.check_contracts import DIALECT, check_message_schema, check_openapi
from tools.check_contracts import check_contracts as check_all

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts"


@pytest.fixture
def contracts(tmp_path: Path) -> Path:
    target = tmp_path / "contracts"
    shutil.copytree(CONTRACTS, target)
    return target


def _schema(**overrides: Any) -> dict[str, Any]:
    schema: dict[str, Any] = {
        "$schema": DIALECT,
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "string", "format": "uuid"}},
        "examples": [{"id": "0193d2a0-0000-7000-8000-000000000000"}],
    }
    schema.update(overrides)
    return schema


def _write(path: Path, data: object) -> Path:
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


@pytest.mark.case("QA-01", "QA-02")
def test_repository_contracts_are_valid() -> None:
    assert check_all(CONTRACTS) == ([], 5)


@pytest.mark.case("QA-02")
def test_valid_schema_passes(tmp_path: Path) -> None:
    assert check_message_schema(_write(tmp_path / "m.json", _schema())) == []


@pytest.mark.case("QA-02")
@pytest.mark.parametrize(
    ("data", "message"),
    [
        (_schema(examples=[{"id": "not-a-uuid"}]), "example #0 is invalid at id: "),
        (_schema(examples=[{"id": "0193d2a0-0000-7000-8000-000000000000"}, {}]), "example #1"),
        (_schema(examples=[]), "'examples' must be a non-empty list"),
        (_schema(examples={"id": "x"}), "invalid JSON Schema: "),
        ({k: v for k, v in _schema().items() if k != "examples"}, "'examples' must be"),
        (_schema(type="record"), "invalid JSON Schema: "),
        (_schema(**{"$schema": "http://json-schema.org/draft-07/schema#"}), "'$schema' must be"),
        ([_schema()], "a schema must be a JSON object"),
    ],
)
def test_broken_schema_fails(tmp_path: Path, data: object, message: str) -> None:
    problems = check_message_schema(_write(tmp_path / "m.json", data))
    assert len(problems) == 1
    assert message in problems[0]
    assert problems[0].startswith(str(tmp_path / "m.json"))


def test_example_errors_point_at_the_root(tmp_path: Path) -> None:
    problems = check_message_schema(_write(tmp_path / "m.json", _schema(examples=[[]])))
    assert problems == [
        f"{tmp_path / 'm.json'}: example #0 is invalid at (root): [] is not of type 'object'"
    ]


@pytest.mark.parametrize("content", [b"{", b"\xff\xfe", None])
def test_unreadable_schema_fails(tmp_path: Path, content: bytes | None) -> None:
    path = tmp_path / "m.json"
    if content is not None:
        path.write_bytes(content)
    [problem] = check_message_schema(path)
    assert "cannot read JSON" in problem


@pytest.mark.case("QA-01")
def test_broken_openapi_fails(contracts: Path) -> None:
    document = yaml.safe_load((contracts / "openapi.yaml").read_text(encoding="utf-8"))
    document["paths"]["/api/v1/payments"]["post"]["responses"] = "nope"
    (contracts / "openapi.yaml").write_text(yaml.safe_dump(document), encoding="utf-8")
    [problem] = check_openapi(contracts / "openapi.yaml")
    assert problem.startswith(f"{contracts / 'openapi.yaml'}: invalid OpenAPI: ")


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("openapi: 3.0.3\ninfo: {}\npaths: {}\n", "not an OpenAPI 3.1 document"),
        ("- a\n", "not an OpenAPI 3.1 document"),
        ("a: [", "cannot read YAML"),
        (None, "cannot read YAML"),
    ],
)
def test_unusable_openapi_fails(tmp_path: Path, content: str | None, message: str) -> None:
    path = tmp_path / "openapi.yaml"
    if content is not None:
        path.write_text(content, encoding="utf-8")
    [problem] = check_openapi(path)
    assert message in problem


def test_long_details_are_cut() -> None:
    assert check_contracts._short("x" * 500) == "x" * 197 + "..."
    assert check_contracts._short("first\nsecond") == "first"
    assert check_contracts._short("") == ""


def test_missing_message_schemas_fail(contracts: Path) -> None:
    shutil.rmtree(contracts / "messages")
    assert check_all(contracts) == ([f"{contracts / 'messages'}: no message schemas"], 0)


def test_main_reports_each_problem(contracts: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write(contracts / "messages" / "payment.process.json", _schema(examples=[]))
    assert check_contracts.main(["--contracts", str(contracts)]) == 1
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("contracts: ") and "'examples' must be" in lines[0]
    assert lines[-1] == "contracts: FAILED (openapi.yaml, 5 message schemas)"


def test_runs_as_a_script() -> None:
    done = subprocess.run(
        [sys.executable, "tools/check_contracts.py"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout == "contracts: OK (openapi.yaml, 5 message schemas)\n"
