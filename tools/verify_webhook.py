"""Standalone check of a received webhook (spec §7.1, Appendix B.2), standard library only.

For a receiver of your own: copy :func:`verify_webhook` into it, or check a captured call::

    python3 tools/verify_webhook.py --secret-file webhook_key --body-file body.json \\
        --timestamp 1796990403 --signature v1=0cf2... --id 9ed0379a-...
    python3 tools/verify_webhook.py --appendix-b      # the control vector of Appendix B.2

``--body-file`` holds the raw body exactly as received (no reformatting, no trailing newline
added). The secret is read from a file, never from the command line, and is never printed.
``--now`` replaces the current Unix time, to check an old capture against the ±300 s window.

Exit codes: 0 — the signature is valid; 1 — it is not (the reason is printed); 2 — bad usage.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import re
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Final

TOLERANCE_SECONDS: Final = 300
_SECRET_RE: Final = re.compile(r"[0-9a-fA-F]{64}")
_TIMESTAMP_RE: Final = re.compile(r"[0-9]{1,12}")

# Appendix B.2 of the specification: the published training secret of the control vector,
# never the key of a stack.
APPENDIX_B_SECRET: Final = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0"  # noqa: S105 - published test vector
APPENDIX_B_BODY: Final = (
    b'{"api_version":"v1","created_at":"2026-12-11T12:00:03.200000Z","data":{"amount":"1500.00",'
    b'"currency":"RUB","failure_code":null,"payment_id":"3689ca50-7e13-44c9-85d8-42779f371ac0",'
    b'"processed_at":"2026-12-11T12:00:03.200000Z","status":"succeeded"},'
    b'"event_id":"9ed0379a-c6e1-484d-b54d-44c5bf79c210","event_type":"payment.succeeded"}'
)
APPENDIX_B_TIMESTAMP: Final = "1796990403"
APPENDIX_B_ID: Final = "9ed0379a-c6e1-484d-b54d-44c5bf79c210"
APPENDIX_B_SIGNATURE: Final = "v1=0cf225a838637926b8d8e78d91ec8caef1b6889a8746906c630444c51fe4e48d"


class InvalidWebhook(Exception):
    """The call must be rejected; the message is a short reason without secret data."""


def verify_webhook(
    secret_hex: str,
    body: bytes,
    timestamp: str,
    signature: str,
    webhook_id: str,
    *,
    now: float | None = None,
    tolerance: int = TOLERANCE_SECONDS,
) -> None:
    """Raise :class:`InvalidWebhook` unless the call is authentic, fresh and consistent.

    ``body`` must be the raw bytes as received; header values are taken as they are.
    """
    secret_hex = secret_hex.rstrip()  # a stray trailing newline in the file is fine (§8.2)
    if _SECRET_RE.fullmatch(secret_hex) is None:
        raise InvalidWebhook("secret must be 64 hex characters")
    key = bytes.fromhex(secret_hex)
    if _TIMESTAMP_RE.fullmatch(timestamp) is None:
        raise InvalidWebhook("X-Webhook-Timestamp is not a Unix time")
    current = time.time() if now is None else now
    if abs(current - int(timestamp)) > tolerance:
        raise InvalidWebhook(f"X-Webhook-Timestamp is outside ±{tolerance} s")
    signed = timestamp.encode("ascii") + b"." + body
    expected = "v1=" + hmac.new(key, signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected.encode(), signature.encode("utf-8", "replace")):
        raise InvalidWebhook("X-Webhook-Signature does not match")
    # Parse only what has been authenticated.
    try:
        event = json.loads(body)
    except ValueError:
        raise InvalidWebhook("body is not JSON") from None
    if not isinstance(event, dict) or event.get("event_id") != webhook_id:
        raise InvalidWebhook("X-Webhook-Id differs from event_id")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="verify_webhook.py",
        description="Check X-Webhook-Signature of a captured call (spec §7.1, Appendix B).",
    )
    parser.add_argument("--appendix-b", action="store_true", help="check the Appendix B vector")
    parser.add_argument("--secret-file", type=Path, help="file with the 64-hex webhook secret")
    parser.add_argument("--body-file", type=Path, help="raw request body as received")
    parser.add_argument("--timestamp", help="X-Webhook-Timestamp")
    parser.add_argument("--signature", help="X-Webhook-Signature")
    parser.add_argument("--id", dest="webhook_id", help="X-Webhook-Id")
    parser.add_argument("--now", type=float, help="Unix time to check the window against")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.appendix_b:
        secret, body = APPENDIX_B_SECRET, APPENDIX_B_BODY
        timestamp, signature, webhook_id = (
            APPENDIX_B_TIMESTAMP,
            APPENDIX_B_SIGNATURE,
            APPENDIX_B_ID,
        )
        now = float(APPENDIX_B_TIMESTAMP) if args.now is None else args.now
    else:
        missing = [
            option
            for option, value in (
                ("--secret-file", args.secret_file),
                ("--body-file", args.body_file),
                ("--timestamp", args.timestamp),
                ("--signature", args.signature),
                ("--id", args.webhook_id),
            )
            if value is None
        ]
        if missing:
            parser.error("missing " + ", ".join(missing))
        try:
            secret = args.secret_file.read_text(encoding="ascii")
            body = args.body_file.read_bytes()
        except (OSError, UnicodeDecodeError) as exc:
            print(f"verify_webhook: cannot read input: {type(exc).__name__}", file=sys.stderr)
            return 2
        timestamp, signature, webhook_id = args.timestamp, args.signature, args.webhook_id
        now = args.now
    try:
        verify_webhook(secret, body, timestamp, signature, webhook_id, now=now)
    except InvalidWebhook as exc:
        print(f"verify_webhook: INVALID: {exc}")
        return 1
    digest = hashlib.sha256(body).hexdigest()
    print(f"verify_webhook: OK: event {webhook_id}, {len(body)} bytes, body sha256 {digest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
