#!/usr/bin/env python3
"""Tests against fake M31 units -- no hardware, no MQTT broker needed.

    python3 tests/test_bridge.py
"""

from __future__ import annotations

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import m31_bridge as m  # noqa: E402
from fake_m31 import FakeM31  # noqa: E402

POLL_MS, COUNTER_MS, HOLD_MS = 10, 50, 150


def opts_for(*fakes: FakeM31, counter_ms: int = COUNTER_MS) -> m.Options:
    raw = {"modules": [{"host": "127.0.0.1", "port": f.port, "id": f"m31_t{i}"}
                       for i, f in enumerate(fakes)],
           "poll_ms": POLL_MS, "counter_ms": counter_ms, "hold_ms": HOLD_MS}
    return m.parse_options(raw)


class Run:
    """Runs bridge modules in the background and collects their output."""

    def __init__(self, opts: m.Options) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()
        self.modules = {c.id: m.Module(c, opts, self.queue) for c in opts.modules}
        self.msgs: list[tuple] = []
        self.tasks: list[asyncio.Task] = []

    async def __aenter__(self) -> "Run":
        self.tasks = [asyncio.create_task(mod.run()) for mod in self.modules.values()]
        self.tasks.append(asyncio.create_task(self._collect()))
        return self

    async def __aexit__(self, *exc) -> None:
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def _collect(self) -> None:
        while True:
            self.msgs.append(await self.queue.get())

    def events(self, mid: str, ch: int | None = None) -> list[tuple]:
        return [(x[3], x[4], x[5]) for x in self.msgs
                if x[1] == mid and x[2] == "event" and (ch is None or x[3] == ch)]

    def kinds(self, mid: str, kind: str) -> list[tuple]:
        return [x[3:] for x in self.msgs if x[1] == mid and x[2] == kind]

    async def until(self, cond, timeout: float = 2.0) -> None:
        t0 = time.monotonic()
        while not cond():
            if time.monotonic() - t0 > timeout:
                raise AssertionError("timed out waiting for condition")
            await asyncio.sleep(0.005)


async def settle() -> None:
    await asyncio.sleep(0.12)


# --- unit tests ---------------------------------------------------------------
def test_names() -> None:
    assert m.module_id("192.168.0.24") == "m31_24"
    assert m.module_id("192.168.1.130") == "m31_130"
    assert m.module_id("m31-garage.local") == "m31_m31_garage_local"
    o = m.parse_options({"modules": [{"host": "192.168.0.24"}, {"host": "192.168.0.26"}]})
    assert [x.id for x in o.modules] == ["m31_24", "m31_26"]
    assert o.modules[0].port == 502 and o.modules[0].unit == 1
    try:
        m.parse_options({"modules": [{"host": "192.168.0.24"}, {"host": "10.0.0.24"}]})
        raise AssertionError("duplicate ids must be rejected")
    except ValueError as exc:
        assert "duplicate" in str(exc)
    o = m.parse_options({"modules": [{"host": "192.168.0.24"},
                                     {"host": "10.0.0.24", "id": "m31_24b"}]})
    assert [x.id for x in o.modules] == ["m31_24", "m31_24b"]
    print("ok  names: 192.168.0.24 -> m31_24, duplicates rejected, id override")


def test_decode_u32() -> None:
    assert m.decode_u32(0x0001, 0x0002, 0) == 0x00010002
    assert m.decode_u32(0x0002, 0x0001, 2) == 0x00010002
    assert m.decode_u32(0x0100, 0x0200, 1) == 0x00010002
    assert m.decode_u32(0xFFFF, 0xFFFF, 0) == -1
    print("ok  counter byte orders")


def test_button() -> None:
    b = m.Button(500)
    assert b.sample(False, 0.0) == []
    assert b.sample(True, 1.0) == ["press"]
    assert b.sample(True, 1.1) == []
    assert b.sample(True, 1.5) == ["hold"]
    assert b.sample(True, 1.9) == []
    assert b.sample(False, 2.0) == ["release"]
    assert b.sample(True, 3.0) == ["press"]
    assert b.sample(False, 3.08) == ["release"]
    # reconcile: counter agrees with polling -> nothing missing
    assert b.reconcile(2) == 0
    # counter saw one more than polling -> one missing, reported once
    assert b.reconcile(1) == 1
    assert b.reconcile(0) == 0
    # polling sees a press the counter has not counted yet -> no double report
    b.sample(True, 4.0)
    assert b.reconcile(0) == 0
    assert b.reconcile(1) == 0
    print("ok  press / hold / release and counter reconciliation")


def test_discovery() -> None:
    o = m.parse_options({"modules": [{"host": "192.168.0.24"}]})
    mod = m.Module(o.modules[0], o, asyncio.Queue())
    mod.di_count, mod.model, mod.firmware = 80, "M31-AXXXA000G-U", "9232-0-13"
    msgs = dict(m.discovery_messages(mod))
    assert len(msgs) == 160
    bs = msgs["homeassistant/binary_sensor/m31_24_di1/config"]
    assert bs["default_entity_id"] == "binary_sensor.m31_24_di1"
    assert bs["unique_id"] == "m31_24_di1"
    assert bs["state_topic"] == "m31/m31_24/di1/state"
    assert bs["device"]["name"] == "M31 192.168.0.24"
    assert bs["device"]["model"] == "M31-AXXXA000G-U"
    ev = msgs["homeassistant/event/m31_24_di80/config"]
    assert ev["default_entity_id"] == "event.m31_24_di80"
    assert ev["unique_id"] == "m31_24_di80_event"
    assert ev["event_types"] == ["press", "hold", "release"]
    assert {"topic": "m31/m31_24/availability"} in ev["availability"]
    print("ok  discovery: binary_sensor.m31_24_di1 ... event.m31_24_di80")


def test_keep_after_reconnect() -> None:
    now = 100.0
    q = [(now - 1, "a", "event", 1, "press", False),
         (now - 9, "a", "event", 2, "press", False),
         (now - 1, "a", "state", 1, True),
         (now - 1, "a", "avail", True)]
    assert m.keep_after_reconnect(q, now) == [q[0]]
    print("ok  after an MQTT outage only fresh events are replayed")


# --- against fake hardware --------------------------------------------------------
async def test_detect_80_and_bus_down() -> None:
    fake = FakeM31(80)
    await fake.start()
    mb = m.ModbusTcp("127.0.0.1", fake.port, 1, 0.5)
    await mb.connect()
    assert await m.detect_di(mb) == 80
    fake.bus_up = False
    assert await m.detect_di(mb) == 0
    await mb.close()
    for n in (4, 16, 20, 256):
        fk = FakeM31(n)
        await fk.start()
        mb = m.ModbusTcp("127.0.0.1", fk.port, 1, 0.5)
        await mb.connect()
        assert await m.detect_di(mb) == n, n
        await mb.close()
        await fk.stop()
    await fake.stop()
    print("ok  input count detected: 4, 16, 20, 80, 256; bus down -> 0")


async def test_press_hold_release() -> None:
    fake = FakeM31(80)
    await fake.start()
    async with Run(opts_for(fake)) as run:
        await run.until(lambda: run.kinds("m31_t0", "discovery"))
        assert run.kinds("m31_t0", "discovery") == [(80,)]
        await settle()
        fake.set(65, True)            # first input of the 4th DI16
        await run.until(lambda: run.events("m31_t0", 65))
        await asyncio.sleep(HOLD_MS / 1000 + 0.05)
        fake.set(65, False)
        await run.until(lambda: len(run.events("m31_t0", 65)) >= 3)
        await settle()
        assert run.events("m31_t0", 65) == [(65, "press", False), (65, "hold", False),
                                            (65, "release", False)], run.events("m31_t0", 65)
        assert (80, True) not in run.kinds("m31_t0", "state")
        assert (65, True) in run.kinds("m31_t0", "state")
    await fake.stop()
    print("ok  di65 press / hold / release, exactly once each")


async def test_recovery_from_counter() -> None:
    fake = FakeM31(80)
    await fake.start()
    async with Run(opts_for(fake)) as run:
        await run.until(lambda: run.kinds("m31_t0", "avail") == [(True,)])
        await settle()
        fake.tap_between_polls(7, times=2)
        await run.until(lambda: len(run.events("m31_t0", 7)) >= 4)
        await settle()
        assert run.events("m31_t0", 7) == [(7, "press", True), (7, "release", True)] * 2
        # a normal press: counter and polling agree -> no extra "recovered" press
        fake.set(8, True)
        await asyncio.sleep(0.03)
        fake.set(8, False)
        await asyncio.sleep(COUNTER_MS / 1000 * 3)
        assert run.events("m31_t0", 8) == [(8, "press", False), (8, "release", False)], \
            run.events("m31_t0", 8)
    await fake.stop()
    print("ok  taps shorter than the poll period recovered from the counter, no doubles")


async def test_counters_off() -> None:
    fake = FakeM31(16)
    await fake.start()
    async with Run(opts_for(fake, counter_ms=0)) as run:
        await run.until(lambda: run.kinds("m31_t0", "avail") == [(True,)])
        await settle()
        fake.tap_between_polls(3)
        await asyncio.sleep(0.15)
        assert run.events("m31_t0") == []
        assert fake.counters[2] == 1      # nobody read (and cleared) the counter
    await fake.stop()
    print("ok  counter_ms 0 leaves the counters alone")


async def test_two_hosts_independent() -> None:
    a, b = FakeM31(80), FakeM31(32)
    await a.start()
    await b.start()
    async with Run(opts_for(a, b)) as run:
        await run.until(lambda: run.kinds("m31_t0", "avail") == [(True,)]
                        and run.kinds("m31_t1", "avail") == [(True,)])
        assert run.kinds("m31_t0", "discovery") == [(80,)]
        assert run.kinds("m31_t1", "discovery") == [(32,)]
        await settle()
        a.set(1, True)
        b.set(32, True)
        await run.until(lambda: run.events("m31_t0", 1) and run.events("m31_t1", 32))
        assert run.events("m31_t1", 1) == [] and run.events("m31_t0", 32) == []
        # host b dies: it goes offline, host a keeps working
        await b.stop()
        await run.until(lambda: run.kinds("m31_t1", "avail")[-1:] == [(False,)], 3)
        a.set(2, True)
        await run.until(lambda: run.events("m31_t0", 2))
        assert run.kinds("m31_t0", "avail") == [(True,)]
    await a.stop()
    print("ok  two hosts: separate devices and inputs; one offline, the other runs")


async def test_bus_down_then_up() -> None:
    fake = FakeM31(48)
    fake.bus_up = False
    await fake.start()
    old = m.BUS_DOWN_RETRY
    m.BUS_DOWN_RETRY = 0.2
    try:
        async with Run(opts_for(fake)) as run:
            await asyncio.sleep(0.15)
            assert run.kinds("m31_t0", "discovery") == []
            assert run.kinds("m31_t0", "avail") in ([], [(False,)])
            fake.bus_up = True
            await run.until(lambda: run.kinds("m31_t0", "discovery") == [(48,)], 3)
            await run.until(lambda: run.kinds("m31_t0", "avail")[-1:] == [(True,)])
    finally:
        m.BUS_DOWN_RETRY = old
    await fake.stop()
    print("ok  internal bus down: no entities, retried, comes up with 48 inputs")


async def test_reconnect_after_restart() -> None:
    fake = FakeM31(16)
    port = await fake.start()
    async with Run(opts_for(fake)) as run:
        await run.until(lambda: run.kinds("m31_t0", "avail") == [(True,)])
        await fake.stop()
        await run.until(lambda: run.kinds("m31_t0", "avail")[-1:] == [(False,)], 3)
        fake.server = await asyncio.start_server(fake._serve, "127.0.0.1", port)
        await run.until(lambda: run.kinds("m31_t0", "avail")[-1:] == [(True,)], 5)
        assert run.kinds("m31_t0", "discovery") == [(16,)]   # same count: not re-announced
    await fake.stop()
    print("ok  module restart: offline, then back online by itself")


async def main() -> None:
    test_names()
    test_decode_u32()
    test_button()
    test_discovery()
    test_keep_after_reconnect()
    await test_detect_80_and_bus_down()
    await test_press_hold_release()
    await test_recovery_from_counter()
    await test_counters_off()
    await test_two_hosts_independent()
    await test_bus_down_then_up()
    await test_reconnect_after_restart()
    print("all tests passed")


if __name__ == "__main__":
    asyncio.run(main())
