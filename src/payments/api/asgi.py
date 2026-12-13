"""Composition root of the API process.

settings → secrets → engine → repository → use cases → ASGI app. The engine is created here
but does not connect: the API starts and answers ``/health/live`` while PostgreSQL is down,
and ``/health/ready`` reports 503 until it is back (spec §3.5). The lifespan disposes the
pool on shutdown.

Run it with ``payments-api`` (``python -m payments.api``), which reads the configuration
once, builds the app with :func:`build_or_exit` and hands it to uvicorn with
``log_config=None`` so uvicorn does not install its plain-text handlers over the JSON log
(spec §7.3). The uvicorn CLI cannot switch its log config off; if it is used anyway
(``uvicorn --factory payments.api.asgi:create``), :func:`create` reconfigures logging after
uvicorn did, so the output is still JSON only.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final, NoReturn

from fastapi import FastAPI

from payments.api.app import create_app
from payments.api.auth import SecurityMiddleware
from payments.api.routes import ApiDeps
from payments.application.create_payment import CreatePayment
from payments.application.get_payment import GetPayment
from payments.db.repo import PgPaymentRepository
from payments.db.session import API_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.observability import configure_logging, get_logger
from payments.settings import ApiSettings

SERVICE: Final = "api"
APPLICATION_NAME: Final = "payments-api"

log = get_logger("payments.api.asgi")


def build_app(settings: ApiSettings) -> SecurityMiddleware:
    """Wire the API for ``settings``. Reads every secret first; a bad one stops the start."""
    secrets = settings.load_secrets()
    policy = settings.build_url_policy()
    engine = database_engine(
        settings,
        secrets.db_password,
        application_name=APPLICATION_NAME,
        command_timeout=API_COMMAND_TIMEOUT_SECONDS,
    )
    repo = PgPaymentRepository(engine)
    deps = ApiDeps(repo=repo, create=CreatePayment(repo, policy), get=GetPayment(repo))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        log.info("api.started")
        try:
            yield
        finally:
            await engine.dispose()
            log.info("api.stopped")

    return create_app(deps, secrets.api_key.get_secret_value().encode(), lifespan)


def _abort(error: BaseException) -> NoReturn:
    # One JSON line with the error class instead of a plain-text traceback (spec §7.3); the
    # message is not logged, a validation error could quote the offending value.
    log.error("api.config_error", error_code=type(error).__name__)
    raise SystemExit(1) from None


def load_settings() -> ApiSettings:
    """Read the settings with logging already in JSON; a bad configuration exits with 1."""
    configure_logging(SERVICE)
    try:
        settings = ApiSettings()
    except Exception as error:  # noqa: BLE001 - every start failure is reported the same way
        _abort(error)
    configure_logging(SERVICE, settings.log_level)
    return settings


def build_or_exit(settings: ApiSettings) -> SecurityMiddleware:
    """:func:`build_app`; a bad secret is one JSON line and exit code 1, like bad settings."""
    try:
        return build_app(settings)
    except Exception as error:  # noqa: BLE001 - e.g. a missing or malformed secret
        _abort(error)


def create() -> SecurityMiddleware:
    """Uvicorn factory: configuration comes from the environment and ``/run/secrets``."""
    return build_or_exit(load_settings())
