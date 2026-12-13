"""Test barriers: stop the real worker at a chosen point of spec §6.4 (implementation plan 5.7).

The fault suite runs the worker as a child process (``python -m tests.barrier_worker_child``)
with the production components, each wrapped at one point where a crash matters:

========================  ==============================================================
:class:`Point`            where the handler or the Publisher stops
========================  ==============================================================
``gateway``               inside the emulator, after the call started, before its outcome
``t2.before_commit``      T2 written (UPDATE payment, handled_at, new rows), not committed
``t2.after_commit``       T2 committed, the delivery not yet acknowledged
``t3.before_commit``      the same for T3 (``webhook.send``)
``t3.after_commit``
``publish.confirmed``     Publisher: positive confirm without return, before published_at
``ack``                   subscriber: right before ``basic.ack`` of the delivery
========================  ==============================================================

**Protocol.** The parent runs a loopback TCP server (:class:`Barriers`) and arms points for a
child through its environment. A child that reaches an armed point opens one connection,
sends one JSON line (point, its pid, ids of the task) and waits for ``go``. The parent either
answers ``go`` or kills the child with SIGKILL while it waits, which is the crash the scenario
is about: nothing after the barrier runs, nothing is closed, rolled back by the process or
acknowledged. An unarmed point costs nothing and talks to no one. No timing guesses: the
parent knows exactly where the child stands, and every wait is bounded and reports what it saw.

**Isolation from production.** Nothing here is reachable from ``src/payments``: the child
entry replaces the component factories in its own process (``pytest.MonkeyPatch``) and passes
the emulator through the ``gateway`` factory parameter of the unchanged
:func:`payments.worker.main.main`. The emulator keeps the stored draw and the failure mode of
the production code; only its 2–5 s wait becomes the ``gateway`` barrier, which returns at
once when the point is not armed.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from enum import StrEnum
from types import TracebackType
from typing import Any, Final, Protocol
from uuid import UUID

import pytest
from aio_pika.abc import AbstractIncomingMessage
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.adapters.gateway import EmulatedGateway
from payments.application.ports import (
    GatewayOutcome,
    GatewayRequest,
    NewOutboxRow,
    StoredTask,
    TaskSnapshot,
    WorkerTransaction,
)
from payments.db.outbox import Lease, OutboxStore
from payments.db.worker_storage import PgWorkerStorage
from payments.domain.constants import GATEWAY_FAILURE_MODE, GatewayFailureMode
from payments.domain.transitions import DeliveryDecision, ProcessDecision
from payments.worker import main as worker_main
from payments.worker import subscriber as subscriber_module
from payments.worker.main import GatewayFactory
from payments.worker.subscriber import RabbitDelivery

ADDRESS_ENV: Final = "FAULT_BARRIER_ADDRESS"
ARMED_ENV: Final = "FAULT_BARRIERS"
# The same variable as tests/worker_gateway_child.py: what the negative draw means.
GATEWAY_MODE_ENV: Final = "IT_GATEWAY_MODE"
LOOPBACK: Final = "127.0.0.1"
GO: Final = b"go\n"
POLL_SECONDS: Final = 0.05


class Point(StrEnum):
    GATEWAY = "gateway"
    T2_BEFORE_COMMIT = "t2.before_commit"
    T2_AFTER_COMMIT = "t2.after_commit"
    T3_BEFORE_COMMIT = "t3.before_commit"
    T3_AFTER_COMMIT = "t3.after_commit"
    CONFIRMED = "publish.confirmed"
    ACK = "ack"


class BarrierBroken(Exception):
    """The parent closed the connection without ``go``: the child must not go on silently."""


# --- child side ---------------------------------------------------------------------------


class BarrierClient:
    """Reports armed points to the parent and waits for its answer."""

    def __init__(self, address: tuple[str, int] | None, armed: frozenset[Point]) -> None:
        if armed and address is None:
            raise ValueError("armed barriers need the parent's address")
        self._address = address
        self._armed = armed

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BarrierClient:
        source = os.environ if env is None else env
        armed = frozenset(Point(name) for name in source.get(ARMED_ENV, "").split(",") if name)
        raw = source.get(ADDRESS_ENV)
        if raw is None:
            return cls(None, armed)
        host, _, port = raw.rpartition(":")
        return cls((host, int(port)), armed)

    async def reach(self, point: Point, **info: str | int) -> None:
        if point not in self._armed:
            return
        assert self._address is not None
        reader, writer = await asyncio.open_connection(*self._address)
        try:
            report = {"point": point.value, "pid": os.getpid(), **info}
            writer.write(json.dumps(report).encode() + b"\n")
            await writer.drain()
            reply = await reader.readline()
        finally:
            writer.close()
        if reply != GO:
            raise BarrierBroken(point.value)


def _task_info(task: StoredTask) -> dict[str, str | int]:
    return {
        "message_id": str(task.message_id),
        "payment_id": str(task.payment_id),
        "kind": task.kind.value,
        "attempt": task.attempt,
    }


class _RecordingTransaction:
    """The real T2/T3; remembers which decision it wrote, for the commit barriers."""

    def __init__(self, inner: WorkerTransaction) -> None:
        self._inner = inner
        self.stage: str | None = None
        self.info: dict[str, str | int] = {}

    async def lock_task(self, message_id: UUID) -> TaskSnapshot | None:
        return await self._inner.lock_task(message_id)

    async def record_process(
        self,
        task: StoredTask,
        decision: ProcessDecision,
        *,
        event_id: UUID | None,
        rows: Sequence[NewOutboxRow],
    ) -> None:
        await self._inner.record_process(task, decision, event_id=event_id, rows=rows)
        self.stage = "t2"
        self.info = {**_task_info(task), "decision": decision.status.value}

    async def record_delivery(
        self, task: StoredTask, decision: DeliveryDecision, *, rows: Sequence[NewOutboxRow]
    ) -> None:
        await self._inner.record_delivery(task, decision, rows=rows)
        self.stage = "t3"
        self.info = {**_task_info(task), "decision": decision.webhook_status.value}


class _BarrierScope:
    """T2/T3 with a barrier right before and right after COMMIT of a written decision.

    A transaction that wrote nothing (a duplicate found after the re-read) passes through.
    """

    def __init__(
        self,
        inner: AbstractAsyncContextManager[WorkerTransaction, None],
        barriers: BarrierClient,
    ) -> None:
        self._inner = inner
        self._barriers = barriers
        self._tx: _RecordingTransaction | None = None

    async def __aenter__(self) -> WorkerTransaction:
        self._tx = _RecordingTransaction(await self._inner.__aenter__())
        return self._tx

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        tx = self._tx
        assert tx is not None
        stage = tx.stage if exc is None else None
        if stage is not None:
            try:
                await self._barriers.reach(Point(f"{stage}.before_commit"), **tx.info)
            except BaseException as stopped:
                await self._inner.__aexit__(type(stopped), stopped, stopped.__traceback__)
                raise
        await self._inner.__aexit__(exc_type, exc, tb)
        if stage is not None:
            await self._barriers.reach(Point(f"{stage}.after_commit"), **tx.info)


class BarrierStorage:
    """:class:`PgWorkerStorage` whose T2/T3 carry the commit barriers."""

    def __init__(self, inner: PgWorkerStorage, barriers: BarrierClient) -> None:
        self._inner = inner
        self._barriers = barriers

    async def probe(self) -> bool:
        return await self._inner.probe()

    async def load_task(self, message_id: UUID) -> TaskSnapshot | None:
        return await self._inner.load_task(message_id)

    def transaction(self) -> AbstractAsyncContextManager[WorkerTransaction, None]:
        return _BarrierScope(self._inner.transaction(), self._barriers)


class BarrierOutboxStore(OutboxStore):
    """The Publisher's store: a barrier between the positive confirm and ``published_at``."""

    def __init__(self, engine: AsyncEngine, *, lease_seconds: int, barriers: BarrierClient) -> None:
        super().__init__(engine, lease_seconds=lease_seconds)
        self._barriers = barriers

    async def mark_published(self, lease: Lease) -> bool:
        await self._barriers.reach(Point.CONFIRMED, message_id=str(lease.outbox_id))
        return await super().mark_published(lease)


class BarrierGateway(EmulatedGateway):
    """The production emulator; its 2–5 s wait is the ``gateway`` barrier instead."""

    def __init__(self, barriers: BarrierClient, *, mode: GatewayFailureMode) -> None:
        super().__init__(mode=mode, sleep=self._emulate)
        self._barriers = barriers
        self._request: GatewayRequest | None = None

    async def charge(self, request: GatewayRequest) -> GatewayOutcome:
        self._request = request
        return await super().charge(request)

    async def _emulate(self, _seconds: float) -> None:
        request = self._request
        assert request is not None
        await self._barriers.reach(
            Point.GATEWAY, payment_id=str(request.payment_id), attempt=request.attempt
        )


class BarrierDelivery(RabbitDelivery):
    """A delivery of ``payments.new`` with a barrier right before ``basic.ack``."""

    def __init__(self, raw: AbstractIncomingMessage, barriers: BarrierClient) -> None:
        super().__init__(raw)
        self._barriers = barriers

    async def ack(self) -> None:
        message = self.message
        await self._barriers.reach(
            Point.ACK, message_id=message.message_id or "", kind=message.type or ""
        )
        await super().ack()


def install(
    barriers: BarrierClient, patch: pytest.MonkeyPatch, env: Mapping[str, str]
) -> GatewayFactory:
    """Swap the component factories of the worker's composition root in this process only.

    Returns the emulator factory for ``main(gateway=...)``: its default is bound when ``main``
    is defined, so replacing the module's ``EmulatedGateway`` would change nothing.
    """
    mode = GatewayFailureMode(env.get(GATEWAY_MODE_ENV, GATEWAY_FAILURE_MODE.value))

    def storage(engine: AsyncEngine) -> BarrierStorage:
        return BarrierStorage(PgWorkerStorage(engine), barriers)

    def outbox_store(engine: AsyncEngine, *, lease_seconds: int) -> BarrierOutboxStore:
        return BarrierOutboxStore(engine, lease_seconds=lease_seconds, barriers=barriers)

    def gateway() -> BarrierGateway:
        return BarrierGateway(barriers, mode=mode)

    def delivery(raw: AbstractIncomingMessage) -> BarrierDelivery:
        return BarrierDelivery(raw, barriers)

    patch.setattr(worker_main, "PgWorkerStorage", storage)
    patch.setattr(worker_main, "OutboxStore", outbox_store)
    patch.setattr(subscriber_module, "RabbitDelivery", delivery)
    return gateway


# --- parent side --------------------------------------------------------------------------


class Child(Protocol):
    """The worker process as the parent sees it; :class:`asyncio.subprocess.Process` fits."""

    @property
    def pid(self) -> int: ...

    @property
    def returncode(self) -> int | None: ...


@dataclass
class Hit:
    """A child waiting at a point. Answer with :meth:`release`, or kill the child."""

    point: Point
    pid: int
    info: dict[str, Any]
    _reader: asyncio.StreamReader = field(repr=False)
    _writer: asyncio.StreamWriter = field(repr=False)

    def matches(self, expected: Mapping[str, str | int]) -> bool:
        return all(self.info.get(key) == value for key, value in expected.items())

    async def abandoned(self, seconds: float = 30.0) -> None:
        """Wait until the child stops waiting here without an answer.

        That happens when the task at the barrier is cancelled (or the child dies): the
        code after the barrier never runs.
        """
        try:
            async with asyncio.timeout(seconds):
                rest = await self._reader.read()
        except TimeoutError:
            raise AssertionError(f"the child still waits at {self.point}") from None
        assert rest == b"", rest
        self.close()

    async def release(self) -> None:
        with contextlib.suppress(ConnectionError):  # the child may be gone already
            self._writer.write(GO)
            await self._writer.drain()
        self.close()

    def close(self) -> None:
        self._writer.close()


class Barriers:
    """The parent's end: arms points for a child and hands out its hits.

    A hit stays pending until a test asks for its point (:meth:`hit`), so two components
    stopped at the same time — say the Publisher after a confirm and the handler in the
    emulator — can be taken in any order.
    """

    def __init__(self) -> None:
        self._pending: list[Hit] = []
        self._arrived = asyncio.Event()
        self._opened: list[Hit] = []
        self._passing = False
        self._server: asyncio.Server | None = None

    @property
    def address(self) -> str:
        assert self._server is not None
        host, port = self._server.sockets[0].getsockname()[:2]
        return f"{host}:{port}"

    def env(self, *armed: Point, gateway_mode: GatewayFailureMode | None = None) -> dict[str, str]:
        """Environment of a child that stops at ``armed``; nothing armed means no stops."""
        values = {ADDRESS_ENV: self.address, ARMED_ENV: ",".join(point.value for point in armed)}
        if gateway_mode is not None:
            values[GATEWAY_MODE_ENV] = gateway_mode.value
        return values

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        line = await reader.readline()
        if not line:
            writer.close()
            return
        report = json.loads(line)
        hit = Hit(Point(report.pop("point")), report.pop("pid"), report, reader, writer)
        self._opened.append(hit)
        if self._passing:
            await hit.release()
            return
        self._pending.append(hit)
        self._arrived.set()

    async def _take(self, point: Point, pid: int, expected: Mapping[str, str | int]) -> Hit | None:
        """A pending hit of ``point`` by ``pid`` matching ``expected``; releases the other
        hits of ``point`` by ``pid`` (the same stop, another task) and drops dead children's."""
        for hit in list(self._pending):
            if hit.pid != pid and hit.point is point:
                self._pending.remove(hit)  # left behind by a killed process
                hit.close()
            elif hit.point is point:
                self._pending.remove(hit)
                if hit.matches(expected):
                    return hit
                await hit.release()
        return None

    async def hit(
        self,
        point: Point,
        process: Child,
        *,
        seconds: float = 30.0,
        **expected: str | int,
    ) -> Hit:
        """The hit of ``point`` by ``process`` whose ids match ``expected``.

        Hits of the same point for other tasks are released on the way; hits of other points
        wait for their own call. A failed wait lists what was pending.
        """
        deadline = time.monotonic() + seconds
        while (found := await self._take(point, process.pid, expected)) is None:
            pending = [f"{hit.point}:{hit.info}" for hit in self._pending]
            assert process.returncode is None, f"worker exited before {point}; pending {pending}"
            assert time.monotonic() < deadline, f"no {point} {expected}; pending {pending}"
            self._arrived.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._arrived.wait(), POLL_SECONDS)
        return found

    async def pass_through(self) -> None:
        """From now on every hit is released at once, the pending ones too."""
        self._passing = True
        pending, self._pending = self._pending, []
        for hit in pending:
            await hit.release()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, LOOPBACK, 0)

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
        for hit in self._opened:
            hit.close()
        if self._server is not None:
            await self._server.wait_closed()


@contextlib.asynccontextmanager
async def barrier_server() -> AsyncIterator[Barriers]:
    barriers = Barriers()
    await barriers.start()
    try:
        yield barriers
    finally:
        await barriers.close()
