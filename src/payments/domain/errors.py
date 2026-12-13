"""Domain-level exceptions. They never carry client supplied values in their messages."""

from __future__ import annotations


class DomainError(Exception):
    """Base class for business rule violations."""


class ValidationFailed(DomainError):
    """A field violates the contract. ``field`` and ``reason`` are safe to show to the client."""

    def __init__(self, field: str, reason: str) -> None:
        super().__init__(f"{field}: {reason}")
        self.field = field
        self.reason = reason


class InvalidJson(DomainError):
    """The body is not acceptable JSON (syntax, duplicates, NaN, encoding, nesting)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class InvalidTransition(DomainError):
    """A state transition that the state machine does not allow."""


class GatewayUnavailableBeforeExecution(DomainError):
    """The emulated gateway failed *before* executing the operation; retry is safe."""
