"""Request preconditions for POST: media type, size limit, Idempotency-Key (spec §3.1)."""

from __future__ import annotations

from typing import Final

from starlette.requests import ClientDisconnect, Request

from payments.api.errors import ProblemError
from payments.domain.constants import IDEMPOTENCY_KEY_PATTERN, MAX_BODY_BYTES

_JSON: Final = "application/json"


def check_content_type(request: Request) -> None:
    """Only ``application/json`` with an optional ``charset=utf-8``; no Content-Encoding."""
    types = request.headers.getlist("content-type")
    if len(types) != 1 or "content-encoding" in request.headers:
        raise ProblemError(415, "unsupported_media_type")
    media, *params = (part.strip() for part in types[0].split(";"))
    if media.lower() != _JSON:
        raise ProblemError(415, "unsupported_media_type")
    for param in params:
        name, sep, value = param.partition("=")
        if not sep or name.strip().lower() != "charset":
            raise ProblemError(415, "unsupported_media_type")
        if value.strip().strip('"').lower() != "utf-8":
            raise ProblemError(415, "unsupported_media_type")
    if len(params) > 1:
        raise ProblemError(415, "unsupported_media_type")


class ClientGone(Exception):
    """The client went away mid-upload; nothing is answered or logged as an error."""


async def read_limited_body(request: Request, limit: int = MAX_BODY_BYTES) -> bytes:
    """413 from Content-Length without reading; otherwise stream and stop at the limit."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isascii() and declared.isdigit():
        significant = declared.lstrip("0")
        if len(significant) > 9 or int(significant or "0") > limit:
            raise ProblemError(413, "body_too_large")
    chunks: list[bytes] = []
    size = 0
    try:
        async for chunk in request.stream():
            size += len(chunk)
            if size > limit:
                raise ProblemError(413, "body_too_large")
            chunks.append(chunk)
    except ClientDisconnect:
        raise ClientGone from None
    return b"".join(chunks)


def idempotency_key(request: Request) -> str:
    values = request.headers.getlist("idempotency-key")
    if len(values) != 1 or IDEMPOTENCY_KEY_PATTERN.fullmatch(values[0]) is None:
        raise ProblemError(400, "invalid_idempotency_key")
    return values[0]
