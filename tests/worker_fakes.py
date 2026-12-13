"""Broker-side doubles for the subscriber: deliveries, the quarantine channel, the consumer."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from payments.application.process_task import IncomingMessage
from payments.domain.messages import InvalidMessageEnvelope

type Events = list[str]


@dataclass
class FakeDelivery:
    """One delivery; records ``ack`` and ``release`` in the shared event log."""

    message: IncomingMessage
    events: Events
    ack_error: Exception | None = None
    release_error: Exception | None = None
    acks: int = 0
    releases: int = 0

    @property
    def body(self) -> bytes:
        return self.message.body

    async def ack(self) -> None:
        self.acks += 1
        self.events.append("ack")
        if self.ack_error is not None:
            raise self.ack_error

    async def release(self) -> None:
        self.releases += 1
        self.events.append("release")
        if self.release_error is not None:
            raise self.release_error


@dataclass
class FakeQuarantine:
    """Confirms every publish unless ``errors`` has an exception for the next one."""

    events: Events
    errors: list[Exception | None] = field(default_factory=list)
    published: list[InvalidMessageEnvelope] = field(default_factory=list)
    attempts: int = 0
    block: asyncio.Event | None = None
    """When set, a publish waits for it, as a confirm that does not come."""

    async def publish(self, envelope: InvalidMessageEnvelope) -> None:
        self.attempts += 1
        self.events.append("publish")
        if self.block is not None:
            await self.block.wait()
        error = self.errors.pop(0) if self.errors else None
        if error is not None:
            raise error
        self.published.append(envelope)


@dataclass
class FakeConsumption:
    events: Events
    start_errors: list[Exception] = field(default_factory=list)
    stop_error: Exception | None = None
    running: bool = True

    async def start(self) -> None:
        self.events.append("start")
        if self.start_errors:
            raise self.start_errors.pop(0)
        self.running = True

    async def stop(self) -> None:
        self.events.append("stop")
        self.running = False
        if self.stop_error is not None:
            raise self.stop_error


@dataclass
class FakeSleep:
    """Records the requested delays instead of waiting; ``gate`` can hold a sleeper."""

    events: Events
    delays: list[float] = field(default_factory=list)
    gate: asyncio.Event | None = None

    async def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)
        self.events.append(f"sleep {seconds:g}")
        if self.gate is not None:
            await self.gate.wait()
        await asyncio.sleep(0)


@dataclass
class ScriptedProbe:
    """Answers from ``script`` (a bool or an exception); ``True`` once it runs out."""

    events: Events
    script: list[bool | Exception] = field(default_factory=list)
    calls: int = 0
    when_called: Callable[[], Awaitable[None]] | None = None

    async def __call__(self) -> bool:
        self.calls += 1
        self.events.append("probe")
        if self.when_called is not None:
            await self.when_called()
        step = self.script.pop(0) if self.script else True
        if isinstance(step, Exception):
            raise step
        return step


async def until(check: Callable[[], bool], steps: int = 500) -> None:
    """Let other tasks run until ``check`` holds; fail instead of hanging."""
    for _ in range(steps):
        if check():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition not reached")
