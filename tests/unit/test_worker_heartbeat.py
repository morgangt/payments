"""Heartbeat file of the worker with a fake clock (spec §8.1, §8.4; OPS-09)."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.settings import WorkerSettings
from payments.worker.heartbeat import (
    FORMAT_VERSION,
    MAX_FILE_BYTES,
    Beat,
    Heartbeat,
    InvalidRecord,
    Record,
    max_age,
    parse_record,
    read_record,
    write_atomically,
)

pytestmark = pytest.mark.unit

WALL = 1_796_990_400.0


@dataclass
class FakeClock:
    now: float = 1000.0

    def __call__(self) -> float:
        return self.now

    def wall(self) -> float:
        return WALL + self.now


def make(path: Path, clock: FakeClock, interval: float = 5.0) -> Heartbeat:
    return Heartbeat(path, interval, clock=clock, wall=clock.wall)


def fields(caplog: pytest.LogCaptureFixture, action: str) -> list[dict[str, Any]]:
    return [getattr(r, "fields", {}) for r in caplog.records if r.getMessage() == action]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "worker-heartbeat.json"


# --- record format --------------------------------------------------------------------------


def test_record_round_trip() -> None:
    record = Record(Beat(12.5, WALL), ("publisher", "subscriber"))
    data = record.to_bytes()
    assert json.loads(data) == {
        "version": FORMAT_VERSION,
        "beat": {"monotonic": 12.5, "wall": WALL},
        "stalled": ["publisher", "subscriber"],
    }
    assert parse_record(data) == record


def test_record_without_beat() -> None:
    data = Record(None, ()).to_bytes()
    assert json.loads(data) == {"version": 1, "beat": None, "stalled": []}
    assert parse_record(data) == Record(None, ())


@given(
    st.floats(min_value=0, max_value=1e9, allow_nan=False),
    st.lists(st.from_regex(r"[a-z][a-z0-9_]{0,31}", fullmatch=True), max_size=5),
)
def test_record_round_trip_property(monotonic: float, stalled: list[str]) -> None:
    record = Record(Beat(monotonic, WALL), tuple(stalled))
    assert parse_record(record.to_bytes()) == record


GOOD_BEAT = {"monotonic": 1.0, "wall": WALL}


@pytest.mark.parametrize(
    "document",
    [
        [],
        "ok",
        {"version": 1, "beat": None},
        {"version": 1, "beat": None, "stalled": [], "extra": 1},
        {"version": 2, "beat": None, "stalled": []},
        {"version": True, "beat": None, "stalled": []},
        {"version": "1", "beat": None, "stalled": []},
        {"version": 1, "beat": [], "stalled": []},
        {"version": 1, "beat": {"monotonic": 1.0}, "stalled": []},
        {"version": 1, "beat": {"monotonic": "1", "wall": WALL}, "stalled": []},
        {"version": 1, "beat": {"monotonic": True, "wall": WALL}, "stalled": []},
        {"version": 1, "beat": {"monotonic": 1.0, "wall": None}, "stalled": []},
        {"version": 1, "beat": GOOD_BEAT, "stalled": "publisher"},
        {"version": 1, "beat": GOOD_BEAT, "stalled": [1]},
        {"version": 1, "beat": GOOD_BEAT, "stalled": ["Publisher"]},
        {"version": 1, "beat": GOOD_BEAT, "stalled": ["x\nok"]},
    ],
)
def test_parse_rejects_unexpected_documents(document: object) -> None:
    with pytest.raises(InvalidRecord):
        parse_record(json.dumps(document).encode())


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"{",
        b"\xff\xfe",
        b'{"version":1,"beat":{"monotonic":NaN,"wall":1},"stalled":[]}',
        b'{"version":1,"beat":{"monotonic":Infinity,"wall":1},"stalled":[]}',
        b" " * (MAX_FILE_BYTES + 1),
    ],
)
def test_parse_rejects_garbage(data: bytes) -> None:
    with pytest.raises(InvalidRecord):
        parse_record(data)


def test_parse_accepts_integer_times() -> None:
    record = parse_record(b'{"version":1,"beat":{"monotonic":5,"wall":7},"stalled":[]}')
    assert record.beat == Beat(5.0, 7.0)


def test_read_record_limits_the_read(path: Path) -> None:
    path.write_bytes(b" " * (MAX_FILE_BYTES * 4))
    with pytest.raises(InvalidRecord, match="too large"):
        read_record(path)


def test_read_record_missing_file(path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        read_record(path)


def test_max_age_is_three_intervals() -> None:
    assert max_age(5.0) == 15.0
    assert max_age(0.5) == 1.5


# --- atomic write ---------------------------------------------------------------------------


def test_write_replaces_atomically_and_leaves_no_temporary(path: Path) -> None:
    path.write_bytes(b"old")
    write_atomically(path, b"new")
    assert path.read_bytes() == b"new"
    assert sorted(p.name for p in path.parent.iterdir()) == [path.name]


def test_write_failure_removes_the_temporary(tmp_path: Path) -> None:
    target = tmp_path / "taken"
    target.mkdir()
    (target / "keep").write_text("x")  # replace() cannot overwrite a non-empty directory
    with pytest.raises(OSError):
        write_atomically(target, b"data")
    assert sorted(p.name for p in tmp_path.iterdir()) == ["taken"]


def test_write_into_missing_directory_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        write_atomically(tmp_path / "absent" / "hb.json", b"data")


# --- registration ---------------------------------------------------------------------------


@pytest.mark.parametrize("interval", [0.0, -1.0, float("nan")])
def test_interval_must_be_positive(path: Path, interval: float) -> None:
    with pytest.raises(ValueError, match="interval"):
        Heartbeat(path, interval)


@pytest.mark.parametrize("name", ["", "Publisher", "1st", "a-b", "x" * 33, "sub scriber"])
def test_register_rejects_bad_names(path: Path, clock: FakeClock, name: str) -> None:
    with pytest.raises(ValueError, match="name"):
        make(path, clock).register(name, 10)


def test_register_twice_is_an_error(path: Path, clock: FakeClock) -> None:
    heartbeat = make(path, clock)
    heartbeat.register("publisher", 10)
    with pytest.raises(ValueError, match="already registered"):
        heartbeat.register("publisher", 10)


@pytest.mark.parametrize("silence", [0.0, -1.0, float("nan")])
def test_register_needs_positive_silence(path: Path, clock: FakeClock, silence: float) -> None:
    with pytest.raises(ValueError, match="max_silence"):
        make(path, clock).register("publisher", silence)


def test_tick_of_unknown_component_is_a_wiring_error(path: Path, clock: FakeClock) -> None:
    with pytest.raises(KeyError):
        make(path, clock).tick("publisher")


def test_ticker_is_bound_to_a_registered_name(path: Path, clock: FakeClock) -> None:
    heartbeat = make(path, clock)
    heartbeat.register("publisher", 10)
    tick = heartbeat.ticker("publisher")
    clock.now += 100
    tick()
    assert heartbeat.beat() is True
    with pytest.raises(KeyError):
        heartbeat.ticker("subscriber")


def test_from_settings(tmp_path: Path) -> None:
    settings = WorkerSettings(heartbeat_path=tmp_path / "hb.json", heartbeat_interval_seconds=2.5)
    heartbeat = Heartbeat.from_settings(settings)
    assert heartbeat.path == tmp_path / "hb.json"
    assert heartbeat.interval == 2.5


def test_settings_default_path_is_on_tmp() -> None:
    settings = WorkerSettings()
    assert settings.heartbeat_path == Path("/tmp/worker-heartbeat.json")  # noqa: S108
    assert settings.heartbeat_interval_seconds == 5.0


# --- beats with a fake clock ----------------------------------------------------------------


def test_beat_without_components_is_healthy(path: Path, clock: FakeClock) -> None:
    heartbeat = make(path, clock)
    assert heartbeat.beat() is True
    assert read_record(path) == Record(Beat(1000.0, WALL + 1000.0), ())


def test_new_component_has_max_silence_to_start(path: Path, clock: FakeClock) -> None:
    heartbeat = make(path, clock)
    heartbeat.register("publisher", 10)
    clock.now += 10  # exactly at the limit: still fresh
    assert heartbeat.beat() is True
    clock.now += 0.001
    assert heartbeat.beat() is False


@pytest.mark.case("OPS-09")
def test_beat_advances_only_while_every_component_ticks(
    path: Path, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="payments.worker.heartbeat")
    heartbeat = make(path, clock)
    heartbeat.register("publisher", 10)
    heartbeat.register("subscriber", 30)
    assert heartbeat.beat() is True
    first = read_record(path).beat

    # The Publisher loop hangs, the subscriber keeps ticking.
    for _ in range(4):
        clock.now += 5
        heartbeat.tick("subscriber")
        heartbeat.beat()
    record = read_record(path)
    assert record.stalled == ("publisher",)
    assert record.beat is not None
    assert first is not None
    assert record.beat.monotonic == 1010.0  # the last beat before the stall, not advanced
    assert heartbeat.stalled() == ("publisher",)

    stalls = fields(caplog, "worker.heartbeat_stalled")
    assert stalls == [{"component": "publisher", "lag_seconds": 15.0}]  # logged once

    # The loop resumes: the beat advances again and the recovery is logged.
    clock.now += 1
    heartbeat.tick("publisher")
    assert heartbeat.beat() is True
    record = read_record(path)
    assert record.stalled == ()
    assert record.beat == Beat(clock.now, clock.wall())
    assert fields(caplog, "worker.heartbeat_recovered") == [{"component": "publisher"}]


def test_stalled_names_are_sorted(path: Path, clock: FakeClock) -> None:
    heartbeat = make(path, clock)
    for name in ("subscriber", "publisher", "listen"):
        heartbeat.register(name, 1)
    clock.now += 2
    assert heartbeat.beat() is False
    assert read_record(path) == Record(None, ("listen", "publisher", "subscriber"))


def test_probe_ticks_a_ready_component(path: Path, clock: FakeClock) -> None:
    ready = {"value": True}
    heartbeat = make(path, clock)
    heartbeat.register("subscriber", 10, probe=lambda: ready["value"])
    clock.now += 100
    assert heartbeat.beat() is True  # an idle but subscribed consumer is alive
    ready["value"] = False
    clock.now += 10
    assert heartbeat.beat() is True
    clock.now += 1
    assert heartbeat.beat() is False
    assert read_record(path).stalled == ("subscriber",)


def test_failing_probe_counts_as_not_ready(
    path: Path, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="payments.worker.heartbeat")

    def probe() -> bool:
        raise RuntimeError("amqp://user:secret@host")

    heartbeat = make(path, clock)
    heartbeat.register("subscriber", 10, probe=probe)
    clock.now += 11
    assert heartbeat.beat() is False
    assert fields(caplog, "worker.heartbeat_probe_failed") == [
        {"component": "subscriber", "error_code": "RuntimeError"}
    ]
    assert "secret" not in caplog.text


def test_write_failure_is_logged_once_and_recovery_too(
    tmp_path: Path, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="payments.worker.heartbeat")
    directory = tmp_path / "run"
    heartbeat = make(directory / "hb.json", clock)
    assert heartbeat.beat() is True  # the component side is healthy; only the write fails
    heartbeat.beat()
    assert fields(caplog, "worker.heartbeat_write_failed") == [
        {"component": "heartbeat", "error_code": "FileNotFoundError"}
    ]
    directory.mkdir()
    heartbeat.beat()
    heartbeat.beat()
    assert fields(caplog, "worker.heartbeat_write_recovered") == [{"component": "heartbeat"}]
    assert read_record(directory / "hb.json").beat is not None


# --- the loop -------------------------------------------------------------------------------


def exists(path: Path) -> bool:
    return path.exists()


def written_by_us(path: Path) -> bool:
    return path.exists() and not path.read_bytes().startswith(b"left")


async def test_run_writes_periodically_and_removes_the_file_on_stop(path: Path) -> None:
    write_atomically(path, b"left over by an earlier process")
    heartbeat = Heartbeat(path, 0.01)
    heartbeat.register("publisher", 60)
    task = asyncio.create_task(heartbeat.run())
    async with asyncio.timeout(2):
        while not written_by_us(path):
            await asyncio.sleep(0.005)
        first = read_record(path).beat
        while read_record(path).beat == first:
            await asyncio.sleep(0.005)
    await heartbeat.stop()
    async with asyncio.timeout(1):
        await task
    assert not exists(path)


async def test_stop_ends_a_long_interval_at_once(path: Path) -> None:
    heartbeat = Heartbeat(path, 3600)
    heartbeat.register("publisher", 60)
    task = asyncio.create_task(heartbeat.run())
    async with asyncio.timeout(1):
        while not exists(path):
            await asyncio.sleep(0.005)
    await heartbeat.stop()
    async with asyncio.timeout(1):
        await task
    assert not exists(path)


async def test_cancelled_run_removes_the_file(path: Path) -> None:
    heartbeat = Heartbeat(path, 3600)
    heartbeat.register("publisher", 60)
    task = asyncio.create_task(heartbeat.run())
    async with asyncio.timeout(1):
        while not exists(path):
            await asyncio.sleep(0.005)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not exists(path)


async def test_run_tolerates_an_unremovable_path(tmp_path: Path, clock: FakeClock) -> None:
    target = tmp_path / "taken"
    target.mkdir()
    (target / "keep").write_text("x")
    heartbeat = make(target, clock, interval=3600)
    heartbeat.register("publisher", 60)
    await heartbeat.stop()
    await heartbeat.run()  # stopped before it started: returns, nothing raised
    assert target.is_dir()


async def test_run_refuses_without_components(path: Path) -> None:
    heartbeat = Heartbeat(path, 0.01)
    with pytest.raises(RuntimeError, match="no component"):
        await heartbeat.run()
    assert not exists(path)
