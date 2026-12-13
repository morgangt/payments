"""Timestamp formatting: RFC 3339, UTC, ``Z`` suffix and exactly six fraction digits."""

from __future__ import annotations

from datetime import UTC, datetime


def format_timestamp(value: datetime) -> str:
    """``isoformat()`` drops zero microseconds and prints ``+00:00``, so format explicitly."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("naive datetime")
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def format_optional(value: datetime | None) -> str | None:
    return None if value is None else format_timestamp(value)
