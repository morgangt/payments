"""``python -m tests.barrier_worker_child``: the real worker entry point with test barriers.

:func:`payments.worker.main.main` runs unchanged with the webhook-mock sender of
:mod:`tests.worker_main_child`; before it starts, :func:`tests.barriers.install` wraps the
handler storage, the Publisher's store and the deliveries of this process with the barriers
armed in its environment (``FAULT_BARRIERS``) and builds the emulator passed as ``gateway``,
in the mode of ``IT_GATEWAY_MODE`` (see :mod:`tests.barriers`).
"""

from __future__ import annotations

import os

import pytest

from payments.worker import main as worker_main
from tests import barriers, worker_main_child

if __name__ == "__main__":
    gateway = barriers.install(barriers.BarrierClient.from_env(), pytest.MonkeyPatch(), os.environ)
    raise SystemExit(worker_main.main(sender=worker_main_child.sender, gateway=gateway))
