"""``payments-api`` / ``python -m payments.api``: serve the API with uvicorn.

The settings, the logging and the secrets are read once, here; uvicorn gets the finished app.
It runs with ``log_config=None`` (its own handlers would print plain text, spec §7.3),
without the access log, the ``Server`` header and proxy header trust: the API sits directly
behind the published port and does not believe client-supplied forwarding headers.
"""

from __future__ import annotations

import uvicorn

from payments.api.asgi import build_or_exit, load_settings


def main() -> None:
    settings = load_settings()
    app = build_or_exit(settings)
    uvicorn.run(
        app,
        host=settings.api_host,
        port=settings.api_port,
        log_config=None,
        access_log=False,
        server_header=False,
        proxy_headers=False,
        lifespan="on",
    )


if __name__ == "__main__":
    main()
