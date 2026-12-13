"""``python -m tests.worker_gateway_child``: the worker entry point with a predictable emulator.

The same process as :mod:`tests.worker_main_child` (the webhook mock is reachable), and the
emulator comes from the gateway factory of :func:`payments.worker.main.main`, the only way to
replace it (spec §6.2, §8.2):

* ``IT_GATEWAY_MODE`` says what the negative draw means (``declined`` or ``transient``);
* every call waits exactly the minimum of 2 s, so the schedule a test observes does not
  depend on a random pause; ``IT_GATEWAY_PAUSE=0`` drops the pause altogether (§6.2 lets
  tests set the duration through dependency injection) for a test that is about the queue
  and the retry schedule rather than the emulator.

The draw itself is still the ``simulate_decline`` stored in T1; nothing else about the worker
changes.
"""

from __future__ import annotations

import asyncio
import os

from payments.adapters.gateway import EmulatedGateway
from payments.domain.constants import GatewayFailureMode
from payments.worker import main as worker_main
from tests.worker_main_child import sender


def _shortest_delay(_choices: int) -> int:
    return 0


async def _no_pause(_seconds: float) -> None:
    return None


def gateway() -> EmulatedGateway:
    mode = GatewayFailureMode(os.environ["IT_GATEWAY_MODE"])
    match os.environ.get("IT_GATEWAY_PAUSE", "min"):
        case "min":
            return EmulatedGateway(mode=mode, sleep=asyncio.sleep, randbelow=_shortest_delay)
        case "0":
            return EmulatedGateway(mode=mode, sleep=_no_pause, randbelow=_shortest_delay)
        case other:
            raise ValueError(f"IT_GATEWAY_PAUSE must be 'min' or '0', not {other!r}")


if __name__ == "__main__":
    raise SystemExit(worker_main.main(sender=sender, gateway=gateway))
