"""``tools/verify_webhook.py``: the standalone receiver check given to reviewers (spec §7.1).

It must agree byte for byte with the service's own signer (Appendix B.2 and random inputs) and
reject every change of body, time, key, ID or signature, without ever printing the secret.
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from tools import verify_webhook
from tools.verify_webhook import InvalidWebhook, main

from payments.adapters.signing import sign
from tests.vectors import APPENDIX_B

pytestmark = pytest.mark.unit

B2 = APPENDIX_B["b2"]
SECRET = B2["secret"]
BODY = B2["body"].encode("utf-8")
TS = str(B2["timestamp"])
SIGNATURE = B2["signature"]
EVENT_ID = B2["event"]["event_id"]
SCRIPT = Path(verify_webhook.__file__)


def _check(
    *,
    secret: str = SECRET,
    body: bytes = BODY,
    timestamp: str = TS,
    signature: str = SIGNATURE,
    webhook_id: str = EVENT_ID,
    now: float | None = None,
) -> None:
    verify_webhook.verify_webhook(
        secret, body, timestamp, signature, webhook_id, now=float(TS) if now is None else now
    )


@pytest.mark.case("WH-02")
def test_embedded_vector_is_appendix_b() -> None:
    assert verify_webhook.APPENDIX_B_SECRET == SECRET
    assert verify_webhook.APPENDIX_B_BODY == BODY
    assert verify_webhook.APPENDIX_B_TIMESTAMP == TS
    assert verify_webhook.APPENDIX_B_SIGNATURE == SIGNATURE
    assert verify_webhook.APPENDIX_B_ID == EVENT_ID
    assert hashlib.sha256(BODY).hexdigest() == B2["body_sha256"]


@pytest.mark.case("WH-02")
def test_appendix_b_vector_verifies() -> None:
    _check()


@pytest.mark.case("WH-02")
def test_appendix_b_option(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--appendix-b"]) == 0
    out = capsys.readouterr().out
    assert f"OK: event {EVENT_ID}, {len(BODY)} bytes, body sha256 {B2['body_sha256']}" in out


@pytest.mark.case("WH-02")
@settings(max_examples=100)
@given(
    key=st.binary(min_size=32, max_size=32),
    timestamp=st.integers(min_value=0, max_value=10**12 - 1),
    event_id=st.uuids().map(str),
    tail=st.binary(max_size=64),
)
def test_agrees_with_the_service_signer(
    key: bytes, timestamp: int, event_id: str, tail: bytes
) -> None:
    body = b'{"event_id":"' + event_id.encode() + b'","x":"' + tail.hex().encode() + b'"}'
    signature = sign(key, timestamp, body)
    verify_webhook.verify_webhook(
        key.hex(), body, str(timestamp), signature, event_id, now=float(timestamp)
    )


@pytest.mark.case("WH-03")
@pytest.mark.parametrize("index", [0, 100, len(BODY) - 1])
def test_any_changed_body_byte_is_rejected(index: int) -> None:
    tampered = bytearray(BODY)
    tampered[index] ^= 0x01
    with pytest.raises(InvalidWebhook, match="Signature does not match"):
        _check(body=bytes(tampered))


@pytest.mark.case("WH-03")
def test_trailing_newline_in_body_is_rejected() -> None:
    with pytest.raises(InvalidWebhook, match="Signature"):
        _check(body=BODY + b"\n")


@pytest.mark.case("WH-03")
def test_changed_timestamp_key_or_signature_is_rejected() -> None:
    with pytest.raises(InvalidWebhook, match="Signature"):
        _check(timestamp=str(int(TS) + 1))
    with pytest.raises(InvalidWebhook, match="Signature"):
        _check(secret="00" * 32)
    flipped = SIGNATURE[:-1] + ("0" if SIGNATURE[-1] != "0" else "1")
    with pytest.raises(InvalidWebhook, match="Signature"):
        _check(signature=flipped)
    with pytest.raises(InvalidWebhook, match="Signature"):
        _check(signature=SIGNATURE.upper())


@pytest.mark.case("WH-03")
@pytest.mark.parametrize("offset", [-300, 0, 300])
def test_window_is_inclusive(offset: int) -> None:
    _check(now=float(TS) + offset)


@pytest.mark.case("WH-03")
@pytest.mark.parametrize("offset", [-301, 301, 10**6])
def test_stale_or_future_timestamp_is_rejected(offset: int) -> None:
    with pytest.raises(InvalidWebhook, match="outside"):
        _check(now=float(TS) + offset)


@pytest.mark.case("WH-03")
@pytest.mark.parametrize("timestamp", ["", "-1", "1.5", " 1796990403", "١٧٩٦", "1" * 13])
def test_malformed_timestamp_is_rejected(timestamp: str) -> None:
    with pytest.raises(InvalidWebhook, match="not a Unix time"):
        _check(timestamp=timestamp)


@pytest.mark.case("WH-03")
@pytest.mark.parametrize(
    "secret", ["", SECRET[:-2], SECRET + "00", "zz" * 32, SECRET[:30] + " " + SECRET[31:]]
)
def test_malformed_secret_is_rejected(secret: str) -> None:
    with pytest.raises(InvalidWebhook, match="64 hex"):
        _check(secret=secret)


def test_secret_with_trailing_newline_and_upper_case_is_accepted() -> None:
    _check(secret=SECRET.upper() + "\n")


@pytest.mark.case("WH-03")
def test_id_must_match_the_signed_event() -> None:
    with pytest.raises(InvalidWebhook, match="X-Webhook-Id"):
        _check(webhook_id="00000000-0000-0000-0000-000000000000")


def test_authentic_non_object_body_is_rejected() -> None:
    for body in (b"[]", b"not json"):
        signature = sign(bytes.fromhex(SECRET), int(TS), body)
        with pytest.raises(InvalidWebhook, match=r"X-Webhook-Id|not JSON"):
            _check(body=body, signature=signature)


def _files(tmp_path: Path, secret: str = SECRET, body: bytes = BODY) -> list[str]:
    key_file = tmp_path / "webhook_key"
    key_file.write_text(secret, encoding="ascii")
    body_file = tmp_path / "body.json"
    body_file.write_bytes(body)
    return ["--secret-file", str(key_file), "--body-file", str(body_file)]


@pytest.mark.case("WH-02")
def test_cli_accepts_a_captured_call(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    argv = [
        *_files(tmp_path),
        *("--timestamp", TS, "--signature", SIGNATURE, "--id", EVENT_ID, "--now", TS),
    ]
    assert main(argv) == 0
    out = capsys.readouterr().out
    assert "OK" in out
    assert SECRET not in out


@pytest.mark.case("WH-03")
def test_cli_rejects_without_printing_the_secret(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = [
        *_files(tmp_path, body=BODY.replace(b"1500.00", b"1500.01")),
        *("--timestamp", TS, "--signature", SIGNATURE, "--id", EVENT_ID, "--now", TS),
    ]
    assert main(argv) == 1
    captured = capsys.readouterr()
    assert "INVALID: X-Webhook-Signature does not match" in captured.out
    assert SECRET not in captured.out + captured.err


def test_cli_checks_the_window_against_the_clock(tmp_path: Path) -> None:
    argv = [*_files(tmp_path), "--timestamp", TS, "--signature", SIGNATURE, "--id", EVENT_ID]
    assert main(argv) == 1  # Appendix B is from 2026-12-11, far outside ±300 s of today


def test_cli_reports_unreadable_input(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    argv = [
        *("--secret-file", str(tmp_path / "missing"), "--body-file", str(tmp_path / "missing")),
        *("--timestamp", TS, "--signature", SIGNATURE, "--id", EVENT_ID),
    ]
    assert main(argv) == 2
    assert "cannot read input: FileNotFoundError" in capsys.readouterr().err


def test_cli_requires_every_value(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--timestamp", TS])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "--secret-file" in err
    assert "--signature" in err


def test_runs_as_a_standalone_script() -> None:
    """Standard library only: it runs isolated, outside the project environment."""
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), "--appendix-b"],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout


def test_secret_can_come_from_a_process_substitution(tmp_path: Path) -> None:
    """The README passes the key as ``<(docker compose exec ... cat ...)``: a pipe, not a file."""
    body_file = tmp_path / "body.json"
    body_file.write_bytes(BODY)
    command = (
        '"$PYTHON" -I "$SCRIPT" --secret-file <(printf %s "$SECRET") --body-file "$BODY"'
        f" --timestamp {TS} --signature {SIGNATURE} --id {EVENT_ID} --now {TS}"
    )
    result = subprocess.run(
        ["bash", "-c", command],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env={
            "PATH": "/usr/bin:/bin",
            "PYTHON": sys.executable,
            "SCRIPT": str(SCRIPT),
            "SECRET": SECRET,
            "BODY": str(body_file),
        },
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout
