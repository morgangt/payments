"""Worker supervisor: start, stop on SIGTERM, never stay half-alive (spec §8.4, §6.1, §8.2).

The worker is a few long-running coroutines (subscriber, Publisher loop, LISTEN, heartbeat)
and the resources they share (broker connections, DB pool, HTTP client). :class:`Supervisor`
runs the coroutines as tasks and owns the order of shutdown:

1. **Stop taking work.** On SIGTERM or SIGINT every component's ``stop()`` is started, in
   registration order: register the subscriber first, so it stops receiving before anything
   else moves; the Publisher stops leasing rows at the same moment. A component without
   ``stop`` is cancelled right away (it has nothing in flight worth waiting for).
2. **Drain.** In-flight work finishes within ``SHUTDOWN_SECONDS`` (20 s, at most 25). A second
   signal ends the wait at once.
3. **Cancel** what is still running and give it :data:`CANCEL_SECONDS` to unwind.
4. **Close** the resources in reverse registration order within :data:`CLOSE_SECONDS`.
   Closers must not settle messages: closing the channel returns an unacknowledged delivery
   to the queue with ``redelivered`` (§6.1 step 6), and an expired lease returns an outbox
   row (§5.3). Process exit closes whatever a closer could not.

Worst case ``25 + 2 + 2 = 29 s`` stays below ``stop_grace_period: 30s``, so Docker never has
to SIGKILL a worker that is following this order.

Wiring of the real components (``worker/main.py``)::

    supervisor.add(
        "subscriber",
        functools.partial(subscriber.run, consumption),
        stop=consumption.stop,  # basic.cancel, then waits for the handler in flight
        cancel_after_stop=True,  # Subscriber.run ends before the broker is stopped
    )
    supervisor.add("publisher", publisher.run, stop=publisher.request_stop)
    supervisor.add("listen", listener.run)  # cancellation only
    supervisor.add("heartbeat", heartbeat.run, stop=heartbeat.stop)
    supervisor.on_close("broker", broker.stop)  # after every component has ended

Any end of a component the supervisor did not ask for — a return, an exception, or a
cancellation it did not issue — is a crash: logged by class name only, it triggers the same
full shutdown (``TaskGroup`` alone would not, a child ending cancelled does not fail the
group). A worker without its subscriber or its Publisher must not look alive. The exit code is
:attr:`ExitCode.OK` after a requested stop and :attr:`ExitCode.FAILED` when a component
failed; ``restart: unless-stopped`` then starts a fresh process.
"""

from __future__ import annotations

import asyncio
import inspect
import signal
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Final

from payments.observability import Logger, get_logger

CANCEL_SECONDS: Final = 2.0
CLOSE_SECONDS: Final = 2.0
SIGNALS: Final = (signal.SIGTERM, signal.SIGINT)

log = get_logger("payments.worker.shutdown")

type Run = Callable[[], Coroutine[Any, Any, None]]
# A stop may be synchronous (``Publisher.request_stop``) or a coroutine function.
type Stop = Callable[[], Awaitable[object] | None]
type Close = Callable[[], Awaitable[object]]


async def _until(event: asyncio.Event) -> None:
    await event.wait()


class ExitCode(IntEnum):
    OK = 0
    FAILED = 1


@dataclass(frozen=True, slots=True)
class _Component:
    name: str
    run: Run
    stop: Stop | None
    cancel_after_stop: bool


@dataclass(frozen=True, slots=True)
class _Closer:
    name: str
    close: Close


class Supervisor:
    """Runs components until a signal or a failure, then shuts everything down in order.

    ``run`` of a component works until stopped; ``stop`` asks it to take no new work and
    may return before or after the in-flight work is done (the supervisor waits for ``run``
    either way, or cancels it as soon as ``stop`` returns with ``cancel_after_stop``). Use
    :meth:`add` for components and :meth:`on_close` for resources.
    """

    def __init__(
        self,
        shutdown_seconds: float,
        *,
        cancel_seconds: float = CANCEL_SECONDS,
        close_seconds: float = CLOSE_SECONDS,
        logger: Logger = log,
    ) -> None:
        if not shutdown_seconds > 0:
            raise ValueError("shutdown_seconds must be positive")
        self.shutdown_seconds = shutdown_seconds
        self.cancel_seconds = cancel_seconds
        self.close_seconds = close_seconds
        self._log = logger
        self._components: list[_Component] = []
        self._closers: list[_Closer] = []
        self._stop_requested = asyncio.Event()
        self._force = asyncio.Event()
        self._stoppers: set[asyncio.Task[None]] = set()
        self._cancelled: set[asyncio.Task[None]] = set()
        self._stopping = False
        self._failed = False

    def add(
        self, name: str, run: Run, *, stop: Stop | None = None, cancel_after_stop: bool = False
    ) -> None:
        """Supervise ``run()``; ``stop()`` starts its graceful stop, else it is cancelled.

        ``cancel_after_stop`` is for a ``run`` that only supervises work done elsewhere, such
        as :meth:`Subscriber.run <payments.worker.subscriber.Subscriber.run>`: ``stop`` drains
        the work, then ``run`` is cancelled instead of being waited for.
        """
        if any(component.name == name for component in self._components):
            raise ValueError(f"component '{name}' is already registered")
        if cancel_after_stop and stop is None:
            raise ValueError("cancel_after_stop needs a stop")
        self._components.append(_Component(name, run, stop, cancel_after_stop))

    def on_close(self, name: str, close: Close) -> None:
        """Release a resource after every component has ended; reverse order of calls."""
        self._closers.append(_Closer(name, close))

    def request_stop(self, reason: str = "requested") -> None:
        """Begin the shutdown; a second request skips the rest of the drain."""
        if self._stop_requested.is_set():
            self._log.warning("worker.shutdown_forced", reason=reason)
            self._force.set()
            return
        self._log.info("worker.shutdown_requested", reason=reason)
        self._stop_requested.set()

    def _install_signals(self, loop: asyncio.AbstractEventLoop) -> None:
        for signum in SIGNALS:
            loop.add_signal_handler(signum, self.request_stop, signum.name)

    @staticmethod
    def _remove_signals(loop: asyncio.AbstractEventLoop) -> None:
        for signum in SIGNALS:
            loop.remove_signal_handler(signum)

    async def run(self) -> ExitCode:
        """Supervise until done; installs the signal handlers for its duration."""
        loop = asyncio.get_running_loop()
        self._install_signals(loop)
        try:
            return await self._supervise()
        finally:
            self._remove_signals(loop)

    async def _supervise(self) -> ExitCode:
        tasks: dict[asyncio.Task[None], _Component] = {
            asyncio.create_task(component.run(), name=component.name): component
            for component in self._components
        }
        self._log.info("worker.started", count=len(tasks))
        requested = asyncio.create_task(_until(self._stop_requested))
        try:
            done, _ = await asyncio.wait({*tasks, requested}, return_when=asyncio.FIRST_COMPLETED)
            # A component that returns together with a stop request has simply stopped.
            self._stopping = self._stop_requested.is_set()
            for task in done - {requested}:
                self._settle(task, tasks.pop(task))
            if not self._stopping:
                # From here on a signal means "do not wait", as a second signal would.
                self._stop_requested.set()
                self._log.error("worker.shutdown_on_failure", reason="component_failed")
            self._stopping = True
            await self._drain(tasks)
        except asyncio.CancelledError:
            # Cancelled from outside: leave nothing running behind.
            leftovers = {*tasks, *self._stoppers}
            for task in leftovers:
                task.cancel()
            await asyncio.gather(*leftovers, return_exceptions=True)
            raise
        finally:
            requested.cancel()
            await self._close()
        code = ExitCode.FAILED if self._failed else ExitCode.OK
        self._log.info("worker.stopped", exit_code=int(code))
        return code

    def _settle(self, task: asyncio.Task[None], component: _Component) -> None:
        """Log how a component ended; any end the supervisor did not ask for is a crash.

        A normal return, an exception and a cancellation the supervisor did not issue are
        treated alike: logged by class name only, the worker shuts down and exits non-zero.
        """
        if task.cancelled():
            if task in self._cancelled:
                self._log.info("worker.component_cancelled", component=component.name)
            else:
                self._crashed(component, "cancelled", "CancelledError")
            return
        error = task.exception()
        if error is not None:
            self._crashed(component, "raised", type(error).__name__)
        elif self._stopping:
            self._log.info("worker.component_stopped", component=component.name)
        else:
            self._crashed(component, "returned", None)

    def _crashed(self, component: _Component, reason: str, error_code: str | None) -> None:
        self._failed = True
        fields: dict[str, Any] = {"component": component.name, "reason": reason}
        if error_code is not None:
            fields["error_code"] = error_code
        self._log.error("worker.component_failed", **fields)

    def _cancel_task(self, task: asyncio.Task[None]) -> None:
        """Cancel on the supervisor's own initiative; such an end is not a crash."""
        self._cancelled.add(task)
        task.cancel()

    async def _stop_one(self, component: _Component, stop: Stop, task: asyncio.Task[None]) -> None:
        try:
            result = stop()
            if inspect.isawaitable(result):
                await result
        except Exception as exc:  # noqa: BLE001 - reported, then the component is cancelled
            # No graceful path left for this one: cancel it instead of waiting for the deadline.
            self._failed = True
            self._log.error(
                "worker.component_stop_failed",
                component=component.name,
                error_code=type(exc).__name__,
            )
            self._cancel_task(task)
            return
        if component.cancel_after_stop:
            self._cancel_task(task)

    async def _drain(self, running: dict[asyncio.Task[None], _Component]) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.shutdown_seconds
        for task, component in running.items():
            if component.stop is None:
                self._cancel_task(task)
            else:
                stopper = self._stop_one(component, component.stop, task)
                self._stoppers.add(asyncio.create_task(stopper))
        waiting: set[asyncio.Task[None]] = {*running, *self._stoppers}
        forced = asyncio.create_task(_until(self._force))
        try:
            while waiting and not forced.done():
                timeout = deadline - loop.time()
                if timeout <= 0:
                    break
                done, _ = await asyncio.wait(
                    {*waiting, forced}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done & waiting:
                    waiting.discard(task)
                    if task in running:
                        self._settle(task, running[task])
        finally:
            forced.cancel()
        if waiting:
            await self._cancel(waiting, running)

    async def _cancel(
        self, waiting: set[asyncio.Task[None]], running: dict[asyncio.Task[None], _Component]
    ) -> None:
        late = sorted(running[task].name for task in waiting if task in running)
        for name in late:
            self._log.warning("worker.shutdown_deadline", component=name)
        for task in waiting:
            self._cancel_task(task)
        done, pending = await asyncio.wait(waiting, timeout=self.cancel_seconds)
        for task in done:
            if task in running:
                self._settle(task, running[task])
        for task in pending:
            if task in running:
                # Ignores cancellation; the process exit will take it down.
                self._failed = True
                self._log.error("worker.component_abandoned", component=running[task].name)

    async def _close(self) -> None:
        current = "-"
        try:
            async with asyncio.timeout(self.close_seconds):
                for closer in reversed(self._closers):
                    current = closer.name
                    try:
                        await closer.close()
                    except Exception as exc:  # noqa: BLE001 - the next resource still closes
                        self._log.warning(
                            "worker.close_failed",
                            component=closer.name,
                            error_code=type(exc).__name__,
                        )
        except TimeoutError:
            self._log.warning("worker.close_timeout", component=current)
