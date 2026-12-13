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
3. **Cancel** what is still running and give it :data:`CANCEL_SECONDS` to unwind. A task that
   ignores the cancellation is *abandoned* (:attr:`Supervisor.abandoned`), never waited for.
4. **Close** the resources in reverse registration order: each closer gets at most
   :data:`CLOSE_SECONDS`, all of them together :data:`CLOSE_BUDGET_SECONDS`; one that times out
   or fails does not stop the next. A closer registered with ``reserve`` keeps that share of
   the budget for itself, so the database pool is still disposed when the broker closers ran
   into their timeouts. Closers must not settle messages: closing the channel
   returns an unacknowledged delivery to the queue with ``redelivered`` (§6.1 step 6), and an
   expired lease returns an outbox row (§5.3). Stop the broker with a short graceful timeout
   or close the AMQP connection directly: the handler in flight was already waited for in
   step 2, waiting for it again here would only eat the budget.
5. **Exit.** :func:`run_worker` cancels whatever is left on the event loop and finalizes the
   async generators, both within :data:`TEARDOWN_SECONDS` together, flushes the logs and ends
   the process with ``os._exit`` — also when a component raised ``SystemExit`` or
   ``KeyboardInterrupt``. A plain ``asyncio.run`` would wait for abandoned tasks without a
   limit, the interpreter shutdown would join busy executor threads, and Python as PID 1 of
   the container ignores a SIGTERM it has no handler for: the worker would hang dead instead
   of being restarted.

Worst case ``25 + 1 + 1.5 + 0.5 = 28 s`` (:data:`STOP_BUDGET_SECONDS`) stays below
``stop_grace_period: 30s``, so Docker never has to SIGKILL a worker.

Entry point of ``worker/main.py``; connections are opened inside ``build``, after the signal
handlers are installed, so a SIGTERM during start-up is a clean stop as well. Register every
closer right after its resource is open, so that a start failing half-way closes exactly what
it opened::

    async def build(supervisor: Supervisor) -> None:
        engine = ...  # the database pool
        supervisor.on_close("database", engine.dispose, reserve=0.5)
        broker = ...  # connect, declare, attach
        supervisor.on_close("broker", broker.stop)  # closed before the database
        supervisor.add(
            "subscriber",
            functools.partial(subscriber.run, consumption),
            stop=functools.partial(subscriber.stop, consumption),  # basic.cancel, then waits
            cancel_after_stop=True,  # Subscriber.run ends before the broker is stopped
        )
        supervisor.add("publisher", publisher.run, stop=publisher.request_stop)
        supervisor.add("listen", listener.run)  # cancellation only
        supervisor.add("heartbeat", heartbeat.run, stop=heartbeat.stop)

    run_worker(Supervisor(settings.shutdown_seconds), build)

Any end of a component the supervisor did not ask for — a return, an exception, or a
cancellation it did not issue — is a crash: logged by class name only, it triggers the same
full shutdown (``TaskGroup`` alone would not, a child ending cancelled does not fail the
group). A worker without its subscriber or its Publisher must not look alive. The exit code is
:attr:`ExitCode.OK` after a requested stop and :attr:`ExitCode.FAILED` when a component
failed, the start failed or something had to be abandoned; ``restart: unless-stopped`` then
starts a fresh process.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import signal
import sys
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Final, NoReturn

from payments.observability import Logger, flush_logging, get_logger

MAX_SHUTDOWN_SECONDS: Final = 25.0  # the settings bound of SHUTDOWN_SECONDS
CANCEL_SECONDS: Final = 1.0
CLOSE_SECONDS: Final = 1.0  # one closer
CLOSE_BUDGET_SECONDS: Final = 1.5  # all closers together
TEARDOWN_SECONDS: Final = 0.5  # left-over tasks and async generators, after the supervisor
STOP_BUDGET_SECONDS: Final = 28.0  # below stop_grace_period: 30s
SIGNALS: Final = (signal.SIGTERM, signal.SIGINT)

log = get_logger("payments.worker.shutdown")

type Run = Callable[[], Coroutine[Any, Any, None]]
# A stop may be synchronous (``Publisher.request_stop``) or a coroutine function.
type Stop = Callable[[], Awaitable[object] | None]
type Close = Callable[[], Awaitable[object]]
type Build = Callable[[Supervisor], Coroutine[Any, Any, None]]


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
    reserve: float


def _error_of(task: asyncio.Task[Any]) -> BaseException | None:
    """The exception a finished task ended with; a cancellation counts as one."""
    if task.cancelled():
        return asyncio.CancelledError()
    return task.exception()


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
        close_budget_seconds: float = CLOSE_BUDGET_SECONDS,
        logger: Logger = log,
    ) -> None:
        if not shutdown_seconds > 0:
            raise ValueError("shutdown_seconds must be positive")
        self.shutdown_seconds = shutdown_seconds
        self.cancel_seconds = cancel_seconds
        self.close_seconds = close_seconds
        self.close_budget_seconds = close_budget_seconds
        self._log = logger
        self._components: list[_Component] = []
        self._closers: list[_Closer] = []
        self._stop_requested = asyncio.Event()
        self._force = asyncio.Event()
        self._stoppers: set[asyncio.Task[None]] = set()
        self._cancelled: set[asyncio.Task[None]] = set()
        self._stopping = False
        self._failed = False
        self._abandoned = False
        self._signals_owned = False
        self._exit_code: int | None = None  # set by run_supervised once the run has ended

    @property
    def abandoned(self) -> bool:
        """A component, a stop, the start or a task left on the loop ignored cancellation."""
        return self._abandoned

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

    def on_close(self, name: str, close: Close, *, reserve: float = 0.0) -> None:
        """Release a resource after every component has ended; reverse order of calls.

        ``reserve`` seconds of the common budget are kept for this closer: the closers that
        run before it cannot use them up.
        """
        if not 0 <= reserve <= self.close_seconds:
            raise ValueError("reserve must be between 0 and close_seconds")
        if sum(closer.reserve for closer in self._closers) + reserve > self.close_budget_seconds:
            raise ValueError("the reserves exceed the close budget")
        self._closers.append(_Closer(name, close, reserve))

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
        """Supervise until done; installs the signal handlers for its duration.

        Under :func:`run_worker` the handlers are installed earlier and stay until the exit.
        """
        if self._signals_owned:
            return await self._supervise()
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
            await self.close()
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
        if pending:
            # Ignores cancellation: never waited for; run_worker bounds the rest and exits.
            self._failed = True
            self._abandoned = True
        for task in pending:
            if task in running:
                self._log.error("worker.component_abandoned", component=running[task].name)

    async def close(self) -> None:
        """Run the closers in reverse order; each bounded, all together bounded too."""
        loop = asyncio.get_running_loop()
        budget_end = loop.time() + self.close_budget_seconds
        reserved = sum(closer.reserve for closer in self._closers)
        for closer in reversed(self._closers):
            # What the closers after this one reserved is not this one's to spend.
            reserved -= closer.reserve
            remaining = budget_end - loop.time() - reserved
            if remaining <= 0:
                self._log.warning("worker.close_skipped", component=closer.name)
                continue
            task = asyncio.create_task(_call(closer.close))
            done, _ = await asyncio.wait({task}, timeout=min(self.close_seconds, remaining))
            if not done:
                # Not awaited after the cancel: a closer ignoring it must not block the next.
                task.cancel()
                self._log.warning("worker.close_timeout", component=closer.name)
                continue
            error = _error_of(task)
            if error is not None:
                self._log.warning(
                    "worker.close_failed", component=closer.name, error_code=type(error).__name__
                )


async def _call(close: Close) -> None:
    await close()


async def _start_and_supervise(supervisor: Supervisor, build: Build, logger: Logger) -> ExitCode:
    """``build`` races a stop request: a SIGTERM during start-up cancels it cleanly."""
    built = asyncio.create_task(build(supervisor))
    requested = asyncio.create_task(_until(supervisor._stop_requested))
    try:
        await asyncio.wait({built, requested}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        requested.cancel()
    if not built.done():
        built.cancel()
        await asyncio.wait({built}, timeout=supervisor.cancel_seconds)
        await supervisor.close()
        if not built.done():
            supervisor._abandoned = True
            logger.error("worker.start_abandoned", component="build")
            return ExitCode.FAILED
        logger.info("worker.stopped", exit_code=int(ExitCode.OK), reason="during_start")
        return ExitCode.OK
    error = _error_of(built)
    if error is not None:
        logger.error("worker.start_failed", component="build", error_code=type(error).__name__)
        await supervisor.close()
        return ExitCode.FAILED
    return await supervisor.run()


def _teardown(loop: asyncio.AbstractEventLoop, seconds: float, logger: Logger) -> int:
    """Cancel every task left on ``loop``, then finalize its async generators; the number of
    tasks still running after ``seconds`` for both steps together.

    Neither step is awaited past the deadline: ``loop.shutdown_asyncgens`` under a timeout
    would still wait for a generator whose ``finally`` swallows the cancellation.
    """
    deadline = loop.time() + seconds
    tasks = [task for task in asyncio.all_tasks(loop) if not task.done()]
    for task in tasks:
        task.cancel()
    pending: set[asyncio.Task[Any]] = set()
    if tasks:
        _, pending = loop.run_until_complete(asyncio.wait(tasks, timeout=seconds))
    if not pending:
        finalizer = loop.create_task(loop.shutdown_asyncgens())
        left = max(0.0, deadline - loop.time())
        _, pending = loop.run_until_complete(asyncio.wait({finalizer}, timeout=left))
        for task in pending:
            task.cancel()  # not awaited: the process ends through os._exit
    if pending:
        logger.error("worker.teardown_abandoned", count=len(pending))
    return len(pending)


def run_supervised(
    supervisor: Supervisor,
    build: Build,
    *,
    teardown_seconds: float = TEARDOWN_SECONDS,
    logger: Logger = log,
) -> int:
    """Run ``build`` and the supervisor on a new event loop; the exit code, teardown bounded.

    The signal handlers are installed before anything else runs and stay to the end. The
    loop is closed only if nothing is left running on it; otherwise the process must end
    through :func:`run_worker`'s ``os._exit``, and the code is :attr:`ExitCode.FAILED`.
    ``SystemExit`` and ``KeyboardInterrupt`` raised by a component leave the event loop at
    once; they propagate after the same bounded teardown. So does one raised during the
    teardown itself, by a task or an async generator that is being finalized.

    The exit code is settled only once the teardown is over, and before the handlers are
    removed: a SIGINT after that cannot change it (see :func:`_escaped`).
    """
    loop = asyncio.new_event_loop()
    supervisor._install_signals(loop)
    supervisor._signals_owned = True
    ended: int | None = None
    try:
        ended = int(loop.run_until_complete(_start_and_supervise(supervisor, build, logger)))
    finally:
        try:
            stragglers = _teardown(loop, teardown_seconds, logger)
            if stragglers:
                supervisor._abandoned = True
            if ended is not None:
                supervisor._exit_code = int(ExitCode.FAILED) if stragglers else ended
        finally:
            supervisor._remove_signals(loop)
        if not stragglers:
            loop.close()
    return int(ExitCode.FAILED) if stragglers else ended


def _flush_and_exit(code: int) -> NoReturn:
    # The signal handlers are gone by now: a SIGINT, or a failing log handler, must not
    # skip the exit and leave the process to the interpreter shutdown.
    try:
        flush_logging()
        for stream in (sys.stdout, sys.stderr):
            with contextlib.suppress(OSError, ValueError):
                stream.flush()
    finally:
        os._exit(code)


def _escaped(supervisor: Supervisor, error: BaseException, logger: Logger) -> int:
    """Exit code for an exception that left :func:`run_supervised`."""
    if isinstance(error, KeyboardInterrupt):
        if supervisor._exit_code is not None:
            return supervisor._exit_code  # SIGINT after the run had ended: keep its code
        if not supervisor._signals_owned:
            return int(ExitCode.OK)  # SIGINT before the handlers were installed: a stop
    logger.error("worker.crashed", error_code=type(error).__name__, exit_code=int(ExitCode.FAILED))
    return int(ExitCode.FAILED)


def run_worker(
    supervisor: Supervisor,
    build: Build,
    *,
    teardown_seconds: float = TEARDOWN_SECONDS,
    logger: Logger = log,
) -> NoReturn:
    """Process entry point: :func:`run_supervised`, flush the logs, ``os._exit`` with its code.

    ``os._exit`` skips the interpreter shutdown, which would otherwise join leftover threads
    and executors without a limit. Nothing may bypass it: ``SystemExit`` or
    ``KeyboardInterrupt`` from a component is a failure (exit code 1, ``worker.crashed``);
    only a SIGINT that lands before the handlers exist is a stop with exit code 0, and one
    that lands after the run has ended keeps the code of that run.
    """
    code = int(ExitCode.FAILED)
    # The outer finally also covers a SIGINT between the two blocks or inside _escaped.
    try:
        try:
            code = run_supervised(
                supervisor, build, teardown_seconds=teardown_seconds, logger=logger
            )
        except BaseException as error:  # noqa: BLE001 - nothing may skip os._exit
            code = _escaped(supervisor, error, logger)
    finally:
        _flush_and_exit(code)
