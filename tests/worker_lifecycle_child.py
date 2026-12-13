"""Child process for ``tests/unit/test_worker_lifecycle_process.py``.

The real :func:`~payments.worker.shutdown.run_worker` and heartbeat with a fake consumer: it
receives one message, works on it for ``--work`` seconds and acknowledges it only if the
work completes. The fake channel reports on close which deliveries were still
unacknowledged; RabbitMQ requeues exactly those when a real channel closes (spec §6.1).
Events go to stdout as ``EVENT <name> <detail>`` lines next to the JSON logs.

``--production`` takes the shape of the real wiring: the handler runs in a task of the
"broker", outside the supervisor; ``stop`` cancels the consumer and waits for the handler
for at most ``--shutdown`` seconds (FastStream's ``graceful_timeout``), then the pause loop
is cancelled (``cancel_after_stop``). ``--stubborn`` adds a component that ignores every
cancellation, to prove that the process still ends within the bound; ``--stubborn-generator``
leaves an async generator whose ``finally`` does the same. ``--system-exit`` adds a component
that raises ``SystemExit`` while a thread of the default executor is busy.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections.abc import AsyncIterator
from pathlib import Path

from payments.observability import configure_logging
from payments.worker.heartbeat import Heartbeat
from payments.worker.shutdown import Build, Supervisor, run_worker

MESSAGE_ID = "m1"


def emit(name: str, detail: str = "") -> None:
    sys.stdout.write(f"EVENT {name} {detail}\n")
    sys.stdout.flush()


class FakeChannel:
    def __init__(self) -> None:
        self.unacked: set[str] = set()

    def deliver(self, message_id: str) -> None:
        self.unacked.add(message_id)
        emit("delivered", message_id)

    def ack(self, message_id: str) -> None:
        self.unacked.discard(message_id)
        emit("ack", message_id)

    async def close(self) -> None:
        emit("closed", "unacked=" + ",".join(sorted(self.unacked)))


class FakeConsumer:
    """The handler runs inside the supervised ``run``."""

    def __init__(self, channel: FakeChannel, work: float, crash: bool) -> None:
        self._channel = channel
        self._work = work
        self._crash = crash
        self._stopped = asyncio.Event()

    @property
    def ready(self) -> bool:
        return not self._stopped.is_set()

    async def run(self) -> None:
        self._channel.deliver(MESSAGE_ID)
        emit("inflight", MESSAGE_ID)
        if self._crash:
            raise RuntimeError("handler bug")
        await asyncio.sleep(self._work)
        self._channel.ack(MESSAGE_ID)
        await self._stopped.wait()

    async def stop(self) -> None:
        emit("stop_receiving")
        self._stopped.set()


class FakeSubscription:
    """FastStream-like: the handler is a task of the broker, ``stop`` waits for it."""

    def __init__(self, channel: FakeChannel, work: float, graceful: float) -> None:
        self._channel = channel
        self._work = work
        self._graceful = graceful
        self._handler: asyncio.Task[None] | None = None
        self.consuming = False

    @property
    def ready(self) -> bool:
        return self.consuming

    async def start(self) -> None:
        self.consuming = True
        self._handler = asyncio.create_task(self._handle())

    async def _handle(self) -> None:
        self._channel.deliver(MESSAGE_ID)
        emit("inflight", MESSAGE_ID)
        await asyncio.sleep(self._work)
        self._channel.ack(MESSAGE_ID)

    async def stop(self) -> None:
        self.consuming = False
        emit("stop_receiving")
        assert self._handler is not None
        await asyncio.wait({self._handler}, timeout=self._graceful)


async def pause_loop() -> None:
    """``Subscriber.run``: waits for pause requests until cancelled."""
    await asyncio.Event().wait()


async def stubborn() -> None:
    while True:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            emit("ignored_cancel")


async def stubborn_generator() -> AsyncIterator[None]:
    try:
        yield None
    finally:
        emit("generator_closing")
        await stubborn()


async def system_exit() -> None:
    loop = asyncio.get_running_loop()
    # The interpreter shutdown would join this thread: a minute of a dead worker.
    _busy.append(loop.run_in_executor(None, time.sleep, 60))
    emit("executor_busy")
    await asyncio.sleep(0.1)
    raise SystemExit(0)


_generators: list[AsyncIterator[None]] = []
_busy: list[asyncio.Future[None]] = []


def build_for(args: argparse.Namespace) -> Build:
    async def build(supervisor: Supervisor) -> None:
        if args.stubborn_generator:
            _generators.append(stubborn_generator())
            await anext(_generators[0])
        if args.system_exit:
            supervisor.add("listen", system_exit)
        heartbeat = Heartbeat(args.heartbeat, 0.05)
        channel = FakeChannel()
        supervisor.on_close("channel", channel.close)
        if args.production:
            subscription = FakeSubscription(channel, args.work, args.shutdown)
            await subscription.start()
            heartbeat.register("subscriber", 1.0, probe=lambda: subscription.ready)
            supervisor.add("subscriber", pause_loop, stop=subscription.stop, cancel_after_stop=True)
        else:
            consumer = FakeConsumer(channel, args.work, args.crash)
            heartbeat.register("subscriber", 1.0, probe=lambda: consumer.ready)
            supervisor.add("subscriber", consumer.run, stop=consumer.stop)
        if args.stubborn:
            supervisor.add("listen", stubborn)
        supervisor.add("heartbeat", heartbeat.run, stop=heartbeat.stop)

    return build


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work", type=float, required=True)
    parser.add_argument("--shutdown", type=float, required=True)
    parser.add_argument("--heartbeat", type=Path, required=True)
    parser.add_argument("--crash", action="store_true")
    parser.add_argument("--stubborn", action="store_true")
    parser.add_argument("--production", action="store_true")
    parser.add_argument("--stubborn-generator", action="store_true")
    parser.add_argument("--system-exit", action="store_true")
    args = parser.parse_args()
    configure_logging("worker", "INFO")
    run_worker(Supervisor(args.shutdown), build_for(args))


if __name__ == "__main__":
    main()
