"""FastAPI application factory."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import Response
from starlette.exceptions import HTTPException as StarletteHTTPException

from payments.api import openapi_docs as docs
from payments.api.auth import SecurityMiddleware
from payments.api.body import ClientGone
from payments.api.errors import FieldError, ProblemError, problem_body, problem_headers
from payments.api.routes import ApiDeps, router
from payments.api.schemas import Problem
from payments.application.ports import StorageError, StorageUnavailable
from payments.observability import get_logger

log = get_logger("payments.api.app")

API_TITLE = "Payments API"
API_VERSION = "1.0.0"


def _problem_response(exc: ProblemError) -> Response:
    body = problem_body(exc.status, exc.code, exc.errors)
    raw = [(k.decode(), v.decode("latin-1")) for k, v in problem_headers(exc.headers)]
    response = Response(content=body, status_code=exc.status)
    for name, value in raw:
        response.headers[name] = value
    return response


async def _on_problem(_: Request, exc: Exception) -> Response:
    assert isinstance(exc, ProblemError)  # noqa: S101 - registered for this type only
    if exc.status >= 500:
        log.warning("http.problem", http_status=exc.status, error_code=exc.code)
    return _problem_response(exc)


async def _on_http(_: Request, exc: Exception) -> Response:
    assert isinstance(exc, StarletteHTTPException)  # noqa: S101
    if exc.status_code == 405:
        allow = (exc.headers or {}).get("Allow", "")
        return _problem_response(ProblemError(405, "method_not_allowed", headers={"Allow": allow}))
    if exc.status_code == 404:
        return _problem_response(ProblemError(404, "not_found"))
    log.error("http.unexpected_status", http_status=exc.status_code)
    return _problem_response(ProblemError(500, "internal_error"))


async def _on_validation(_: Request, exc: Exception) -> Response:
    return _problem_response(
        ProblemError(422, "validation_error", errors=[FieldError("request", "invalid")])
    )


async def _on_storage(_: Request, exc: Exception) -> Response:
    log.warning("storage.unavailable", error_code="service_unavailable")
    return _problem_response(ProblemError(503, "service_unavailable", headers={"Retry-After": "2"}))


async def _on_storage_error(_: Request, exc: Exception) -> Response:
    # The repository has logged the safe error code at ERROR; a retry would not help (§3.5).
    return _problem_response(ProblemError(500, "internal_error"))


async def _on_client_gone(_: Request, exc: Exception) -> Response:
    # Nobody is listening any more; this is not a server error.
    log.info("http.client_disconnected")
    return Response(status_code=400)


async def _on_unexpected(_: Request, exc: Exception) -> Response:
    # The outer middleware logs the error; the client never sees a traceback.
    return _problem_response(ProblemError(500, "internal_error"))


def build_openapi(app: FastAPI) -> dict[str, Any]:
    doc = get_openapi(
        title=API_TITLE,
        version=API_VERSION,
        openapi_version="3.1.0",
        summary="Асинхронный сервис обработки платежей",
        routes=app.routes,
        servers=[
            {
                "url": "http://127.0.0.1:8000",
                "description": "Локальный стенд (вне локального стенда нужен TLS)",
            }
        ],
    )
    components = doc.setdefault("components", {})
    schemas = components.setdefault("schemas", {})
    ref = "#/components/schemas/{model}"
    for model in (Problem, docs.PaymentCreate, docs.PaymentEvent):
        schema = model.model_json_schema(ref_template=ref, mode="serialization")
        schemas.update(schema.pop("$defs", {}))
        schemas[model.__name__] = schema
    components["headers"] = docs.COMPONENT_HEADERS
    components["parameters"] = docs.COMPONENT_PARAMETERS
    components["securitySchemes"] = docs.SECURITY_SCHEMES
    doc["security"] = [{"ApiKeyAuth": []}]
    return doc


def create_app(
    deps: ApiDeps,
    api_key: bytes,
    lifespan: Callable[[FastAPI], AbstractAsyncContextManager[None]] | None = None,
) -> SecurityMiddleware:
    """Return the ASGI app: the security middleware wraps everything, including 404/405."""

    @asynccontextmanager
    async def _noop(_: FastAPI) -> AsyncIterator[None]:
        yield

    app = FastAPI(
        title=API_TITLE,
        version=API_VERSION,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        # No 307 to a slash-less path built from the client's Host: unknown paths are 404.
        redirect_slashes=False,
        lifespan=lifespan or _noop,
    )
    app.state.deps = deps
    app.include_router(router)
    handlers: dict[Any, Callable[[Request, Exception], Awaitable[Response]]] = {
        ProblemError: _on_problem,
        StarletteHTTPException: _on_http,
        RequestValidationError: _on_validation,
        StorageUnavailable: _on_storage,
        StorageError: _on_storage_error,
        ClientGone: _on_client_gone,
        Exception: _on_unexpected,
    }
    for exc_type, handler in handlers.items():
        app.add_exception_handler(exc_type, handler)

    def _openapi() -> dict[str, Any]:
        if app.openapi_schema is None:
            app.openapi_schema = build_openapi(app)
        return app.openapi_schema

    app.openapi = _openapi  # type: ignore[method-assign]
    return SecurityMiddleware(app, api_key)
