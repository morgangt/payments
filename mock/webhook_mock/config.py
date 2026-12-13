"""Mock settings from the environment. Only its own volume and the webhook secret (§7.3)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from payments.adapters.signing import decode_secret

DEFAULT_DB_PATH: Final = Path("/data/mock.sqlite3")
DEFAULT_KEY_FILE: Final = Path("/run/secrets/webhook_key")
DEFAULT_MAX_BODY_BYTES: Final = 64 * 1024
DEFAULT_HOST: Final = "0.0.0.0"  # noqa: S104 - reachable only on the Compose delivery network
DEFAULT_PORT: Final = 8080


@dataclass(frozen=True, slots=True)
class MockSettings:
    db_path: Path = DEFAULT_DB_PATH
    key_file: Path = DEFAULT_KEY_FILE
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> MockSettings:
        source = os.environ if env is None else env
        return cls(
            db_path=Path(source.get("MOCK_DB_PATH", str(DEFAULT_DB_PATH))),
            key_file=Path(source.get("MOCK_WEBHOOK_KEY_FILE", str(DEFAULT_KEY_FILE))),
        )


def load_secret(path: Path) -> bytes:
    """Read and decode the webhook secret. The value never appears in errors or logs."""
    try:
        text = path.read_text(encoding="ascii")
    except OSError, UnicodeDecodeError:
        raise RuntimeError("webhook secret file is not readable") from None
    try:
        return decode_secret(text)
    except ValueError:
        raise RuntimeError("webhook secret file must hold 64 hex characters") from None
