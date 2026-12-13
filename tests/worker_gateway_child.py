"""``python -m tests.worker_gateway_child``: the worker entry point with a predictable emulator.

The same process as :mod:`tests.worker_main_child` (the webhook mock is reachable), and the
emulator comes from the gateway factory of :func:`payments.worker.main.main`, the only way to
replace it (spec §6.2, §8.2): ``IT_GATEWAY_MODE`` says what the negative draw means and every
call waits exactly the minimum of 2 s, so the schedule a test observes does not depend on a
random pause. The draw itself is still the ``simulate_decline`` stored in T1; nothing else
about the worker changes.
"""

from __future__ import annotations

import os

from payments.adapters.gateway import EmulatedGateway
from payments.domain.constants import GatewayFailureMode
from payments.worker import main as worker_main
from tests.worker_main_child import sender


def _shortest_delay(_choices: int) -> int:
    return 0


def gateway() -> EmulatedGateway:
    return EmulatedGateway(
        mode=GatewayFailureMode(os.environ["IT_GATEWAY_MODE"]), randbelow=_shortest_delay
    )


if __name__ == "__main__":
    raise SystemExit(worker_main.main(sender=sender, gateway=gateway))
