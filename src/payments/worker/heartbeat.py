"""Worker heartbeat file for the container healthcheck (spec §8.1, §8.4, §7.3).

Every long-running part of the worker registers here with the longest silence it may keep
and calls :meth:`Heartbeat.tick` while it makes progress, idle loops included (the Publisher
wakes at least every ``OUTBOX_POLL_MS``; the subscriber reports a ready subscription through
a probe, so an empty queue does not look like a hang). A background loop rewrites the file
every ``HEARTBEAT_INTERVAL_SECONDS``; the beat in it advances only while *every* registered
component is within its silence limit. A stuck Publisher loop or a lost subscription
therefore makes the file stale, and ``python -m payments.tools.health worker`` fails.

``max_silence`` must exceed the longest step a component may legitimately take without a
tick. For the Publisher one step is a claim, a publish and a closing UPDATE, or a pause on
storage errors: register it with more than ``PUBLISH_TIMEOUT_SECONDS`` + 1 s of publish
grace + three statements of the worker role's ``statement_timeout`` (10 s each, spec §2.2)
+ ``STORAGE_BACKOFF_CAP_SECONDS`` (5 s), i.e. about 45 s with the defaults; the subscriber
with a probe on its consumption state and a few heartbeat intervals.

The file lives on the tmpfs ``/tmp`` of the container (``HEARTBEAT_PATH``, default
``/tmp/worker-heartbeat.json``) and is replaced atomically (temporary file + ``rename``), so
the reader never sees a half-written document. Its content::

    {"version": 1, "beat": {"monotonic": 81234.5, "wall": 1796990400.0}, "stalled": []}

``beat`` is ``null`` until the first healthy beat. ``monotonic`` is ``CLOCK_MONOTONIC``, shared
by all processes of one kernel, so the age seen by the healthcheck is immune to wall-clock
steps; ``wall`` is only for people. ``stalled`` names the silent components, which turns a
failed healthcheck into a diagnosis (OPS-09). The file holds no identifiers or secrets.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import math
import os
import re
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from payments.observability import Logger, get_logger
from payments.settings import WorkerSettings

FORMAT_VERSION: Final = 1
# The healthcheck tolerates two missed writes: older than three intervals is stale.
STALE_AFTER_INTERVALS: Final = 3
MAX_FILE_BYTES: Final = 4096
NAME_PATTERN: Final = re.compile(r"[a-z][a-z0-9_]{0,31}")

log = get_logger("payments.worker.heartbeat")

type Clock = Callable[[], float]
type Probe = Callable[[], bool]


def max_age(interval: float) -> float:
    """Age after which the healthcheck calls the heartbeat stale."""
    return STALE_AFTER_INTERVALS * interval


@dataclass(slots=True)
class _Component:
    max_silence: float
    last_tick: float
    probe: Probe | None
    stalled: bool = False


@dataclass(frozen=True, slots=True)
class Beat:
    monotonic: float
    wall: float


@dataclass(frozen=True, slots=True)
class Record:
    """The parsed heartbeat file."""

    beat: Beat | None
    stalled: tuple[str, ...]

    def to_bytes(self) -> bytes:
        beat = (
            None
            if self.beat is None
            else {"monotonic": self.beat.monotonic, "wall": self.beat.wall}
        )
        document = {"version": FORMAT_VERSION, "beat": beat, "stalled": list(self.stalled)}
        return json.dumps(document, separators=(",", ":"), allow_nan=False).encode()


class InvalidRecord(ValueError):
    """The heartbeat file is not a document this module wrote."""


def _number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise InvalidRecord("beat time is not a finite number")
    return float(value)


def parse_record(data: bytes) -> Record:
    """Strict reader: anything unexpected is :class:`InvalidRecord`, never a healthy verdict."""
    if len(data) > MAX_FILE_BYTES:
        raise InvalidRecord("file too large")
    try:
        document = json.loads(data)
    except ValueError:
        raise InvalidRecord("not JSON") from None
    if not isinstance(document, dict) or set(document) != {"version", "beat", "stalled"}:
        raise InvalidRecord("unexpected document")
    if document["version"] != FORMAT_VERSION or isinstance(document["version"], bool):
        raise InvalidRecord("unsupported version")
    raw_beat = document["beat"]
    beat: Beat | None = None
    if raw_beat is not None:
        if not isinstance(raw_beat, dict) or set(raw_beat) != {"monotonic", "wall"}:
            raise InvalidRecord("unexpected beat")
        beat = Beat(_number(raw_beat["monotonic"]), _number(raw_beat["wall"]))
    stalled = document["stalled"]
    if not isinstance(stalled, list) or not all(
        isinstance(name, str) and NAME_PATTERN.fullmatch(name) for name in stalled
    ):
        raise InvalidRecord("unexpected stalled list")
    return Record(beat, tuple(stalled))


def read_record(path: Path) -> Record:
    """Read and parse ``path``; ``OSError`` (missing file included) is left to the caller."""
    with path.open("rb") as file:
        data = file.read(MAX_FILE_BYTES + 1)
    return parse_record(data)


def write_atomically(path: Path, data: bytes) -> None:
    """Replace ``path`` with ``data`` via a temporary file in the same directory."""
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
        Path(temporary).replace(path)
    except BaseException:
        with contextlib.suppress(OSError):
            Path(temporary).unlink()
        raise


async def _wait(event: asyncio.Event, seconds: float) -> bool:
    """``True`` if ``event`` is set within ``seconds``."""
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        return False
    return True


class Heartbeat:
    """Liveness of the registered components, published as a file.

    Runs as a supervised component itself (:meth:`run` / :meth:`stop`); on stop the file is
    removed, so a worker that is shutting down is no longer reported healthy.
    """

    def __init__(
        self,
        path: Path,
        interval: float,
        *,
        clock: Clock = time.monotonic,
        wall: Clock = time.time,
        logger: Logger = log,
    ) -> None:
        if not interval > 0:
            raise ValueError("interval must be positive")
        self.path = path
        self.interval = interval
        self._clock = clock
        self._wall = wall
        self._log = logger
        self._components: dict[str, _Component] = {}
        self._beat: Beat | None = None
        self._write_failed = False
        self._stopping = asyncio.Event()

    @classmethod
    def from_settings(cls, settings: WorkerSettings) -> Heartbeat:
        return cls(settings.heartbeat_path, settings.heartbeat_interval_seconds)

    def register(self, name: str, max_silence: float, *, probe: Probe | None = None) -> None:
        """Watch ``name``; it is stalled when silent for more than ``max_silence`` seconds.

        The silence counts from registration, so a component has ``max_silence`` to start.
        With ``probe`` the heartbeat ticks ``name`` itself whenever the probe returns ``True``
        at a beat: for state that is healthy without activity, such as a ready subscription.
        """
        if not NAME_PATTERN.fullmatch(name):
            raise ValueError("component name must match [a-z][a-z0-9_]{0,31}")
        if name in self._components:
            raise ValueError(f"component '{name}' is already registered")
        if not max_silence > 0:
            raise ValueError("max_silence must be positive")
        self._components[name] = _Component(max_silence, self._clock(), probe)

    def tick(self, name: str) -> None:
        """``name`` made progress now. An unknown name is a wiring error and raises."""
        self._components[name].last_tick = self._clock()

    def ticker(self, name: str) -> Callable[[], None]:
        """``tick`` bound to a registered ``name``, for a component's ``heartbeat`` callback
        (``Publisher(heartbeat=...)``); an unknown name fails here, at wiring time."""
        if name not in self._components:
            raise KeyError(name)
        return functools.partial(self.tick, name)

    def _probe(self, name: str, component: _Component) -> None:
        if component.probe is None:
            return
        try:
            ready = component.probe()
        except Exception as exc:  # noqa: BLE001 - a broken probe is a not-ready component
            self._log.warning(
                "worker.heartbeat_probe_failed", component=name, error_code=type(exc).__name__
            )
            return
        if ready:
            component.last_tick = self._clock()

    def stalled(self) -> tuple[str, ...]:
        """Run the probes, log stall transitions and return the silent components, sorted."""
        silent: list[str] = []
        for name, component in sorted(self._components.items()):
            self._probe(name, component)
            silence = self._clock() - component.last_tick
            if silence > component.max_silence:
                silent.append(name)
                if not component.stalled:
                    self._log.warning(
                        "worker.heartbeat_stalled", component=name, lag_seconds=silence
                    )
            elif component.stalled:
                self._log.info("worker.heartbeat_recovered", component=name)
            component.stalled = silence > component.max_silence
        return tuple(silent)

    def beat(self) -> bool:
        """One step of the loop: advance the beat if nobody is stalled, then write the file.

        Returns ``True`` when the beat advanced. A failed write is logged, not raised: the file
        then goes stale and the healthcheck reports it, which is the right outcome.
        """
        stalled = self.stalled()
        if not stalled:
            self._beat = Beat(self._clock(), self._wall())
        try:
            write_atomically(self.path, Record(self._beat, stalled).to_bytes())
        except OSError as exc:
            if not self._write_failed:
                self._log.error(
                    "worker.heartbeat_write_failed",
                    component="heartbeat",
                    error_code=type(exc).__name__,
                )
            self._write_failed = True
        else:
            if self._write_failed:
                self._log.info("worker.heartbeat_write_recovered", component="heartbeat")
            self._write_failed = False
        return not stalled

    def _remove(self) -> None:
        with contextlib.suppress(OSError):
            self.path.unlink(missing_ok=True)

    async def run(self) -> None:
        """Beat every ``interval`` until :meth:`stop`; a file of an earlier process goes first.

        Refuses to start without registered components: such a heartbeat would report a
        worker healthy whatever its loops do.
        """
        if not self._components:
            raise RuntimeError("no component is registered with the heartbeat")
        self._remove()
        try:
            while not self._stopping.is_set():
                self.beat()
                await _wait(self._stopping, self.interval)
        finally:
            self._remove()

    async def stop(self) -> None:
        self._stopping.set()
