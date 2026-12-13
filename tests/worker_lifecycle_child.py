"""Child process for ``tests/unit/test_worker_lifecycle_process.py``.

A real :class:`~payments.worker.shutdown.Supervisor` with the real heartbeat and a fake
consumer: it receives one message, works on it for ``--work`` seconds and acknowledges it
only if the work completes. The fake channel reports on close which deliveries were still
unacknowledged; RabbitMQ requeues exactly those when a real channel closes (spec §6.1).
Events go to stdout as ``EVENT <name> <detail>`` lines next to the JSON logs.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from payments.observability import configure_logging
from payments.worker.heartbeat import Heartbeat
from payments.worker.shutdown import Supervisor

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


async def amain(args: argparse.Namespace) -> int:
    supervisor = Supervisor(args.shutdown)
    heartbeat = Heartbeat(args.heartbeat, 0.05)
    channel = FakeChannel()
    consumer = FakeConsumer(channel, args.work, args.crash)
    heartbeat.register("subscriber", 1.0, probe=lambda: consumer.ready)
    supervisor.add("subscriber", consumer.run, stop=consumer.stop)
    supervisor.add("heartbeat", heartbeat.run, stop=heartbeat.stop)
    supervisor.on_close("channel", channel.close)
    return int(await supervisor.run())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work", type=float, required=True)
    parser.add_argument("--shutdown", type=float, required=True)
    parser.add_argument("--heartbeat", type=Path, required=True)
    parser.add_argument("--crash", action="store_true")
    configure_logging("worker", "INFO")
    return asyncio.run(amain(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
