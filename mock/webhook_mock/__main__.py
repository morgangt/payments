"""``python -m webhook_mock``: serve the mock on ``MOCK_HOST:MOCK_PORT`` (``0.0.0.0:8080``)."""

from __future__ import annotations

import os

import uvicorn

from webhook_mock.config import DEFAULT_HOST, DEFAULT_PORT


def main() -> None:
    uvicorn.run(
        "webhook_mock.app:create_app",
        factory=True,
        host=os.environ.get("MOCK_HOST", DEFAULT_HOST),
        port=int(os.environ.get("MOCK_PORT", str(DEFAULT_PORT))),
        proxy_headers=False,
        server_header=False,
        access_log=False,
    )


if __name__ == "__main__":
    main()
