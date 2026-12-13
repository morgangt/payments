"""A handler wired to in-memory storage, the real emulator and a scripted webhook receiver."""

from __future__ import annotations

from dataclasses import dataclass, field

from payments.application.process_payment import ProcessPaymentStage
from payments.application.process_task import ProcessTask
from payments.application.send_webhook import SendWebhookStage
from payments.application.tasks import TaskOutcome
from payments.domain.constants import DeliveryError, GatewayFailureMode
from tests.fakes import (
    FakeWorkerStorage,
    OutboxRecord,
    RecordingGateway,
    ScriptedSender,
    message_for,
)

# Appendix B.2 test secret.
SECRET = bytes.fromhex("0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0")
START_UNIX = 1_796_990_400.0


@dataclass
class Clock:
    now: float = START_UNIX

    def __call__(self) -> float:
        return self.now


@dataclass
class Worker:
    storage: FakeWorkerStorage
    gateway: RecordingGateway
    sender: ScriptedSender
    clock: Clock
    handle: ProcessTask
    outcomes: list[TaskOutcome] = field(default_factory=list)

    async def run(self, row: OutboxRecord) -> TaskOutcome:
        outcome = await self.handle(message_for(row))
        self.outcomes.append(outcome)
        return outcome

    def wait_for(self, row: OutboxRecord) -> None:
        """Let both clocks reach ``available_at`` of ``row``, as the publisher would."""
        lag = (row.available_at - self.storage.now).total_seconds()
        if lag > 0:
            self.storage.advance(lag)
            self.clock.now += lag

    async def drain(self, max_steps: int = 50) -> list[TaskOutcome]:
        """Process ready work in publisher order until none is left."""
        done: list[TaskOutcome] = []
        for _ in range(max_steps):
            work = self.storage.pending_work()
            if not work:
                return done
            self.wait_for(work[0])
            done.append(await self.run(work[0]))
        raise AssertionError("work did not drain")


def make_worker(
    *script: int | DeliveryError,
    mode: GatewayFailureMode = GatewayFailureMode.DECLINED,
) -> Worker:
    storage = FakeWorkerStorage()
    gateway = RecordingGateway(mode)
    sender = ScriptedSender(*script)
    clock = Clock()
    payment_stage = ProcessPaymentStage(storage, gateway)
    webhook_stage = SendWebhookStage(storage, sender, SECRET, clock=clock)
    return Worker(
        storage, gateway, sender, clock, ProcessTask(storage, payment_stage, webhook_stage)
    )
