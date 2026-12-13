"""``payments-api`` / ``python -m payments.api``: serve the API with uvicorn.

Uvicorn runs with ``log_config=None`` (its own handlers would print plain text, spec §7.3),
without the access log, the ``Server`` header and proxy header trust: the API sits directly
behind the published port and does not believe client-supplied forwarding headers.
"""

from __future__ import annotations

from typing import Final

import uvicorn

from payments.api.asgi import SERVICE
from payments.observability import configure_logging
from payments.settings import ApiSettings

FACTORY: Final = "payments.api.asgi:create"


def main() -> None:
    configure_logging(SERVICE)
    settings = ApiSettings()
    uvicorn.run(
        FACTORY,
        factory=True,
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
