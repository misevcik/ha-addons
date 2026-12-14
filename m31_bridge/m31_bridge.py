#!/usr/bin/env python3
"""Ebyte M31 -> MQTT bridge for Home Assistant (one or more M31 hosts).

Polls the digital inputs of every configured M31 host over Modbus TCP fast
enough for pushbutton light switches (default every 30 ms) and publishes the
input states and button events to Home Assistant over MQTT. Home Assistant's
own modbus integration cannot poll faster than once a second.

Each M31 host is handled independently: its own TCP connection, its own poll
loop, its own Home Assistant device. One host going offline does not affect
the others.

How a press can never be lost
-----------------------------
* Fast path: all inputs of a host are read with ONE request (FC02) every
  poll_ms. A rising edge is a "press" -- that is what lights react to.
* Safety net: the M31 counts rising edges in hardware (holding registers
  0x2CEC + 2*input, 32 bit, cleared on read). Every counter_ms the bridge reads
  the counters; if the hardware saw more presses than the fast path, the
  missing ones are emitted as presses marked "recovered". This catches taps
  shorter than the poll period (down to the 6 ms input filter).
  The bridge must be the only reader of these counters: reading clears them.

The number of inputs is detected at start-up, so a host with 4x DI16
expansion modules simply shows up with 80 inputs.

Usage:
    ./m31_bridge.py                                # add-on mode: /data/options.json + MQTT
    ./m31_bridge.py --host 192.168.0.24 --print     # standalone, print to the terminal
    ./m31_bridge.py --host 192.168.0.24 --diag      # same + timing report on Ctrl-C
    ./m31_bridge.py --host 192.168.0.24 --set-filter 10
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import ipaddress
import json
import logging
import os
import re
import socket
import struct
import sys
import time

LOG = logging.getLogger("m31")

# --- M31 register map (M31-U User Manual V1.4) ------------------------------
MAX_DI = 256              # host + up to 15 expansion modules x 16
REG_COUNTER = 0x2CEC      # DI edge counter, 2 registers per input
REG_COUNTER_CLEAR = 0x2710  # 0 = cleared on read (default), 1 = manual clear
REG_COUNTER_ORDER = 0x0C34  # 32-bit word/byte order: 0 AB-CD, 1 BA-DC, 2 CD-AB, 3 DC-BA
REG_MODEL = 0x0C20        # 12 registers, ASCII
REG_FIRMWARE = 0x0C2C     # 8 registers, ASCII
REG_DI_FILTER = 0x0DA3
MAX_REGS = 124            # stay under the 125-register Modbus limit, even number
EXC_ILLEGAL_ADDRESS = 0x02

EVENT_TYPES = ("press", "hold", "release")
EVENT_MAX_AGE = 5.0       # s; an older queued event is dropped, a light must not toggle late
BUS_DOWN_RETRY = 30.0     # s


# --- configuration -------------------------------------------------------------
@dataclasses.dataclass
class ModuleCfg:
    id: str
    host: str
    port: int = 502
    unit: int = 1
    invert: bool = False


@dataclasses.dataclass
class Options:
    modules: list[ModuleCfg]
    poll_ms: int = 30
    counter_ms: int = 200
    hold_ms: int = 500
    timeout_ms: int = 500


def module_id(host: str) -> str:
    """Name from the address, pattern module_ip: 192.168.0.24 -> m31_24."""
    try:
        return f"m31_{ipaddress.ip_address(host).packed[-1]}"
    except ValueError:
        return "m31_" + re.sub(r"[^a-z0-9]+", "_", host.lower()).strip("_")


def parse_options(raw: dict) -> Options:
    mods = []
    for m in raw.get("modules") or []:
        host = str(m["host"]).strip()
        mid = (m.get("id") or "").strip() or module_id(host)
        if not re.fullmatch(r"[a-z0-9_]+", mid):
            raise ValueError(f"id '{mid}' may only contain a-z, 0-9 and _")
        mods.append(ModuleCfg(mid, host, int(m.get("port") or 502),
                              int(m.get("unit") or 1), bool(m.get("invert", False))))
    if not mods:
        raise ValueError("no modules configured")
    ids = [m.id for m in mods]
    dup = sorted({i for i in ids if ids.count(i) > 1})
    if dup:
        raise ValueError(f"duplicate module id {dup}: set 'id' for these modules")
    return Options(mods, int(raw.get("poll_ms", 30)), int(raw.get("counter_ms", 200)),
                   int(raw.get("hold_ms", 500)), int(raw.get("timeout_ms", 500)))


# --- minimal Modbus TCP client ----------------------------------------------
class ModbusError(Exception):
    def __init__(self, fc: int, code: int) -> None:
        super().__init__(f"modbus exception fc={fc:#04x} code={code:#04x}")
        self.code = code


class ModbusTcp:
    """One request in flight at a time; TCP_NODELAY so a request is not held by Nagle."""

    def __init__(self, host: str, port: int, unit: int, timeout: float) -> None:
        self.host, self.port, self.unit, self.timeout = host, port, unit, timeout
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.txid = 0

    async def connect(self) -> None:
        self.reader, self.writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port), self.timeout * 4)
        sock = self.writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    async def close(self) -> None:
        if self.writer is not None:
            self.writer.close()
            with contextlib.suppress(Exception):
                await self.writer.wait_closed()
        self.reader = self.writer = None

    async def request(self, fc: int, data: bytes) -> bytes:
        """Send one PDU, return the response data after the function code.

        A timeout or a mismatched reply raises; the caller drops the connection,
        so a late reply can never be mistaken for the answer to a later request.
        """
        assert self.reader is not None and self.writer is not None
        self.txid = (self.txid + 1) & 0xFFFF
        pdu = bytes([fc]) + data
        self.writer.write(struct.pack(">HHHB", self.txid, 0, len(pdu) + 1, self.unit) + pdu)
        await self.writer.drain()
        head = await asyncio.wait_for(self.reader.readexactly(6), self.timeout)
        txid, proto, length = struct.unpack(">HHH", head)
        body = await asyncio.wait_for(self.reader.readexactly(length), self.timeout)
        if proto != 0 or txid != self.txid:
            raise ConnectionError(f"bad reply (txid {txid}, expected {self.txid})")
        rfc = body[1]
        if rfc & 0x80:
            raise ModbusError(fc, body[2])
        if rfc != fc:
            raise ConnectionError(f"reply fc {rfc:#04x} to request fc {fc:#04x}")
        return body[2:]

    async def read_bits(self, address: int, count: int) -> list[bool]:
        data = await self.request(0x02, struct.pack(">HH", address, count))
        raw = data[1:1 + data[0]]
        return [bool(raw[i // 8] >> (i % 8) & 1) for i in range(count)]

    async def read_regs(self, address: int, count: int) -> list[int]:
        data = await self.request(0x03, struct.pack(">HH", address, count))
        return list(struct.unpack(f">{data[0] // 2}H", data[1:1 + data[0]]))

    async def write_reg(self, address: int, value: int) -> None:
        await self.request(0x06, struct.pack(">HH", address, value))


def decode_u32(hi: int, lo: int, order: int) -> int:
    """Two counter registers -> value, per register 0x0C34 (0 = AB-CD)."""
    def swap(w: int) -> int:
        return ((w & 0xFF) << 8) | (w >> 8)
    if order in (1, 3):
        hi, lo = swap(hi), swap(lo)
    if order in (2, 3):
        hi, lo = lo, hi
    v = (hi << 16) | lo
    return v - (1 << 32) if v & 0x80000000 else v


def regs_to_str(regs: list[int]) -> str:
    raw = b"".join(struct.pack(">H", r) for r in regs)
    return raw.split(b"\0")[0].decode("ascii", "replace").strip()


async def detect_di(mb: ModbusTcp) -> int:
    """Largest N for which 'read N inputs from 0' succeeds. 0 = internal bus down."""
    async def ok(n: int) -> bool:
        try:
            await mb.read_bits(0, n)
            return True
        except ModbusError as exc:
            if exc.code == EXC_ILLEGAL_ADDRESS:
                return False
            raise
    lo, hi = 0, MAX_DI
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if await ok(mid):
            lo = mid
        else:
            hi = mid - 1
    return lo


# --- button logic ----------------------------------------------------------------
class Button:
    """Turns polled level samples into press / hold / release events.

    'press' fires on the leading edge so a light reacts the instant the button
    goes down; 'hold' once after hold_ms; 'release' on every release.
    'seen' counts presses found by polling, 'hw' presses counted by the M31.
    """

    def __init__(self, hold_ms: int) -> None:
        self.hold_s = hold_ms / 1000
        self.level = False
        self.pressed_at = 0.0
        self.hold_sent = False
        self.seen = 0
        self.hw = 0

    def sample(self, level: bool, now: float) -> list[str]:
        events: list[str] = []
        if level and not self.level:
            self.pressed_at = now
            self.hold_sent = False
            self.seen += 1
            events.append("press")
        elif not level and self.level:
            events.append("release")
        elif level and not self.hold_sent and now - self.pressed_at >= self.hold_s:
            self.hold_sent = True
            events.append("hold")
        self.level = level
        return events

    def reconcile(self, hw_delta: int) -> int:
        """Add presses counted by the M31, return how many polling missed.

        Counters are read just before the inputs, so a press the counter holds
        has always had a chance to show up in polling. A press seen by polling
        but not yet by the counter only makes the difference negative for one
        round; it is never reported twice.
        """
        self.hw += hw_delta
        missing = self.hw - self.seen
        if missing > 0:
            self.seen = self.hw
            return missing
        return 0


# --- one M31 host ------------------------------------------------------------------
class Module:
    def __init__(self, cfg: ModuleCfg, opts: Options, out: asyncio.Queue) -> None:
        self.cfg, self.opts, self.out = cfg, opts, out
        self.online = False
        self.di_count = 0
        self.levels: list[bool] = []
        self.model = "M31"
        self.firmware = ""
        self.counter_order = 0
        self.counter_manual = False
        self.last_counter: list[int] = []
        self.buttons: list[Button] = []
        self.stats = Stats()

    def emit(self, *msg) -> None:
        try:
            self.out.put_nowait((time.monotonic(), self.cfg.id) + msg)
        except asyncio.QueueFull:
            LOG.warning("%s: output queue full, message dropped", self.cfg.id)

    def set_online(self, online: bool) -> None:
        if online != self.online:
            self.online = online
            self.emit("avail", online)

    async def run(self) -> None:
        while True:
            mb = ModbusTcp(self.cfg.host, self.cfg.port, self.cfg.unit,
                           self.opts.timeout_ms / 1000)
            retry = 2.0
            try:
                await mb.connect()
                if await self.identify(mb):
                    self.set_online(True)
                    await self.poll(mb)
                else:
                    retry = BUS_DOWN_RETRY
            except asyncio.CancelledError:
                raise
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError,
                    ConnectionError, ModbusError) as exc:
                self.stats.errors += 1
                LOG.warning("%s (%s): %s: %s -- reconnecting", self.cfg.id, self.cfg.host,
                            type(exc).__name__, exc)
            finally:
                await mb.close()
                self.set_online(False)
            await asyncio.sleep(retry)

    async def identify(self, mb: ModbusTcp) -> bool:
        with contextlib.suppress(ModbusError):
            self.model = regs_to_str(await mb.read_regs(REG_MODEL, 12)) or "M31"
        with contextlib.suppress(ModbusError):
            self.firmware = regs_to_str(await mb.read_regs(REG_FIRMWARE, 8))
        with contextlib.suppress(ModbusError):
            self.counter_order = (await mb.read_regs(REG_COUNTER_ORDER, 1))[0]
        with contextlib.suppress(ModbusError):
            self.counter_manual = (await mb.read_regs(REG_COUNTER_CLEAR, 1))[0] == 1
        count = await detect_di(mb)
        if count == 0:
            LOG.error("%s (%s): the M31 answers but has no inputs -- its internal bus "
                      "is down (yellow BUS LED off). Power-cycle it, then double-click "
                      "Reload. Retrying in %.0f s.", self.cfg.id, self.cfg.host, BUS_DOWN_RETRY)
            return False
        if count != self.di_count:
            self.di_count = count
            self.levels = [False] * count
            self.emit("discovery", count)
        self.buttons = [Button(self.opts.hold_ms) for _ in range(count)]
        self.last_counter = [0] * count
        LOG.info("%s (%s): %s fw %s, %d inputs, counters %s", self.cfg.id, self.cfg.host,
                 self.model, self.firmware or "?", count,
                 "off" if self.opts.counter_ms <= 0 else
                 ("cumulative" if self.counter_manual else "cleared on read"))
        return True

    async def read_counters(self, mb: ModbusTcp) -> list[int]:
        """Presses counted by the M31 since the previous read, per input."""
        values: list[int] = []
        per_req = MAX_REGS // 2
        for first in range(0, self.di_count, per_req):
            n = min(per_req, self.di_count - first)
            regs = await mb.read_regs(REG_COUNTER + 2 * first, 2 * n)
            values += [decode_u32(regs[2 * i], regs[2 * i + 1], self.counter_order)
                       for i in range(n)]
        if not self.counter_manual:
            return [max(v, 0) for v in values]
        deltas = [v - last if v >= last else v for v, last in zip(values, self.last_counter)]
        self.last_counter = values
        return deltas

    async def poll(self, mb: ModbusTcp) -> None:
        loop = asyncio.get_running_loop()
        period = self.opts.poll_ms / 1000
        cperiod = self.opts.counter_ms / 1000
        use_counters = cperiod > 0
        if use_counters:
            await self.read_counters(mb)      # discard what piled up while we were away
        first = True
        next_tick = next_cnt = loop.time()
        last_tick = None
        while True:
            next_tick += period
            delay = next_tick - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            else:
                next_tick = loop.time()       # fell behind: resync, do not burst
            t0 = loop.time()
            if last_tick is not None:
                self.stats.intervals.append((t0 - last_tick) * 1000)
            last_tick = t0

            deltas = None
            if use_counters and t0 >= next_cnt:
                deltas = await self.read_counters(mb)
                next_cnt = max(next_cnt + cperiod, t0)
            t1 = loop.time()
            bits = await mb.read_bits(0, self.di_count)
            now = loop.time()
            self.stats.rtts.append((now - t1) * 1000)
            self.stats.polls += 1

            for i, level in enumerate(bits):
                if self.cfg.invert:
                    level = not level
                if first or level != self.levels[i]:
                    self.levels[i] = level
                    self.emit("state", i + 1, level)
                for ev in self.buttons[i].sample(level, now):
                    self.stats.event(i + 1, ev, now)
                    self.emit("event", i + 1, ev, False)
            if deltas is not None:
                for i, d in enumerate(deltas):
                    missing = self.buttons[i].reconcile(d)
                    for _ in range(missing):
                        LOG.info("%s di%d: press recovered from the hardware counter",
                                 self.cfg.id, i + 1)
                        self.stats.recovered += 1
                        self.emit("event", i + 1, "press", True)
                        self.emit("event", i + 1, "release", True)
            first = False


# --- MQTT / Home Assistant ------------------------------------------------------
BRIDGE_TOPIC = "m31/bridge/status"


def discovery_messages(mod: Module, prefix: str = "homeassistant") -> list[tuple[str, dict]]:
    mid = mod.cfg.id
    device = {
        "identifiers": [mid],
        "name": f"M31 {mod.cfg.host}",
        "manufacturer": "Ebyte",
        "model": mod.model,
        "configuration_url": f"http://{mod.cfg.host}",
    }
    if mod.firmware:
        device["sw_version"] = mod.firmware
    avail = {"availability": [{"topic": BRIDGE_TOPIC}, {"topic": f"m31/{mid}/availability"}],
             "availability_mode": "all"}
    msgs = []
    for ch in range(1, mod.di_count + 1):
        uid = f"{mid}_di{ch}"
        msgs.append((f"{prefix}/binary_sensor/{uid}/config", {
            "name": f"DI{ch}", "unique_id": uid,
            "default_entity_id": f"binary_sensor.{uid}",
            "state_topic": f"m31/{mid}/di{ch}/state",
            "payload_on": "ON", "payload_off": "OFF",
            "device": device, **avail}))
        msgs.append((f"{prefix}/event/{uid}/config", {
            "name": f"DI{ch}", "unique_id": f"{uid}_event",
            "default_entity_id": f"event.{uid}",
            "state_topic": f"m31/{mid}/di{ch}/event",
            "event_types": list(EVENT_TYPES),
            "device": device, **avail}))
    return msgs


def keep_after_reconnect(queued: list[tuple], now: float) -> list[tuple]:
    """While MQTT was down: states and availability are re-sent in full anyway,
    events are kept only while still fresh."""
    return [m for m in queued if m[2] == "event" and now - m[0] <= EVENT_MAX_AGE]


async def mqtt_publisher(modules: dict[str, Module], queue: asyncio.Queue) -> None:
    import aiomqtt  # only needed in add-on mode
    host = os.getenv("MQTT_HOST", "core-mosquitto")
    port = int(os.getenv("MQTT_PORT", "1883"))
    user = os.getenv("MQTT_USER") or None
    password = os.getenv("MQTT_PASS") or None
    prefix = os.getenv("HA_DISCOVERY_PREFIX", "homeassistant")

    async def publish_module(mqtt, mod: Module) -> None:
        for topic, payload in discovery_messages(mod, prefix):
            await mqtt.publish(topic, json.dumps(payload), retain=True)
        await mqtt.publish(f"m31/{mod.cfg.id}/availability",
                           "online" if mod.online else "offline", retain=True)
        for ch, level in enumerate(mod.levels, 1):
            await mqtt.publish(f"m31/{mod.cfg.id}/di{ch}/state", "ON" if level else "OFF",
                               retain=True)

    while True:
        try:
            async with aiomqtt.Client(host, port=port, username=user, password=password,
                                      will=aiomqtt.Will(BRIDGE_TOPIC, b"offline", retain=True)
                                      ) as mqtt:
                LOG.info("MQTT connected to %s:%s", host, port)
                queued = []
                while not queue.empty():
                    queued.append(queue.get_nowait())
                for mod in modules.values():
                    if mod.di_count:
                        await publish_module(mqtt, mod)
                await mqtt.publish(BRIDGE_TOPIC, "online", retain=True)
                for msg in keep_after_reconnect(queued, time.monotonic()):
                    await handle(mqtt, modules, msg, publish_module)
                while True:
                    await handle(mqtt, modules, await queue.get(), publish_module)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # aiomqtt.MqttError and friends
            LOG.warning("MQTT: %s: %s -- reconnecting in 3 s", type(exc).__name__, exc)
            await asyncio.sleep(3)


async def handle(mqtt, modules: dict[str, Module], msg: tuple, publish_module) -> None:
    ts, mid, kind, *rest = msg
    base = f"m31/{mid}"
    if kind == "state":
        ch, level = rest
        await mqtt.publish(f"{base}/di{ch}/state", "ON" if level else "OFF", retain=True)
    elif kind == "event":
        ch, ev, recovered = rest
        if time.monotonic() - ts > EVENT_MAX_AGE:
            return
        payload = {"event_type": ev}
        if recovered:
            payload["recovered"] = True
        await mqtt.publish(f"{base}/di{ch}/event", json.dumps(payload))
    elif kind == "avail":
        await mqtt.publish(f"{base}/availability", "online" if rest[0] else "offline",
                           retain=True)
    elif kind == "discovery":
        await publish_module(mqtt, modules[mid])


async def printer(queue: asyncio.Queue) -> None:
    """Standalone output: one line per state change / event."""
    t_start = time.monotonic()
    known: dict[tuple[str, int], bool] = {}
    while True:
        ts, mid, kind, *rest = await queue.get()
        t = f"{ts - t_start:8.3f}"
        if kind == "state":
            prev = known.get((mid, rest[0]))
            known[(mid, rest[0])] = rest[1]
            if prev is not None and prev != rest[1]:   # skip the initial dump of all states
                print(f"{t}  {mid}_di{rest[0]:<3} {'ON' if rest[1] else 'off'}", flush=True)
        elif kind == "event":
            mark = "  (recovered from counter)" if rest[2] else ""
            print(f"{t}  {mid}_di{rest[0]:<3} {rest[1]}{mark}", flush=True)
        elif kind == "avail":
            print(f"{t}  {mid} {'online' if rest[0] else 'OFFLINE'}", flush=True)
        elif kind == "discovery":
            print(f"{t}  {mid} {rest[0]} inputs", flush=True)


# --- diagnostics -------------------------------------------------------------------
class Stats:
    def __init__(self) -> None:
        self.polls = 0
        self.errors = 0
        self.recovered = 0
        self.intervals: list[float] = []
        self.rtts: list[float] = []
        self.presses: dict[int, int] = {}
        self.down: dict[int, float] = {}
        self.durations: list[float] = []

    def event(self, ch: int, ev: str, now: float) -> None:
        if ev == "press":
            self.presses[ch] = self.presses.get(ch, 0) + 1
            self.down[ch] = now
        elif ev == "release" and ch in self.down:
            self.durations.append((now - self.down.pop(ch)) * 1000)

    @staticmethod
    def pct(values: list[float], q: float) -> float:
        if not values:
            return float("nan")
        s = sorted(values)
        return s[min(len(s) - 1, int(q * len(s)))]

    def report(self, mid: str, poll_ms: int) -> str:
        p = self.pct
        lines = [f"{mid}: polls {self.polls}, errors/reconnects {self.errors}",
                 f"  poll interval ms  target {poll_ms}  p50 {p(self.intervals, .5):.1f}"
                 f"  p99 {p(self.intervals, .99):.1f}  max {max(self.intervals or [0]):.1f}",
                 f"  read time ms      p50 {p(self.rtts, .5):.1f}  p99 {p(self.rtts, .99):.1f}"
                 f"  max {max(self.rtts or [0]):.1f}",
                 f"  presses seen by polling {sum(self.presses.values())},"
                 f" recovered from counters {self.recovered}"]
        for ch in sorted(self.presses):
            lines.append(f"    di{ch}: {self.presses[ch]}")
        if self.durations:
            lines.append(f"  shortest press seen {min(self.durations):.0f} ms")
        return "\n".join(lines)


# --- entry point ---------------------------------------------------------------------
async def set_filter(opts: Options, value: int) -> None:
    if not 1 <= value <= 16:
        sys.exit("filter must be 1..16")
    for cfg in opts.modules:
        mb = ModbusTcp(cfg.host, cfg.port, cfg.unit, opts.timeout_ms / 1000)
        try:
            await mb.connect()
            await mb.write_reg(REG_DI_FILTER, value)
            print(f"{cfg.id}: DI filter set to {value} (~{value} ms)")
        finally:
            await mb.close()


async def amain(args: argparse.Namespace) -> None:
    if args.host:
        raw = {"modules": [{"host": h} for h in args.host]}
        for k in ("poll_ms", "counter_ms", "hold_ms"):
            if getattr(args, k) is not None:
                raw[k] = getattr(args, k)
    else:
        with open(args.options) as f:
            raw = json.load(f)
    try:
        opts = parse_options(raw)
    except (ValueError, KeyError) as exc:
        sys.exit(f"Configuration error: {exc}. Add at least one module with 'host'.")

    if args.set_filter is not None:
        await set_filter(opts, args.set_filter)
        return

    queue: asyncio.Queue = asyncio.Queue(maxsize=20000)
    modules = {cfg.id: Module(cfg, opts, queue) for cfg in opts.modules}
    for cfg in opts.modules:
        LOG.info("module %s: %s:%d unit %d", cfg.id, cfg.host, cfg.port, cfg.unit)
    LOG.info("poll %d ms, counters %s, hold %d ms", opts.poll_ms,
             f"every {opts.counter_ms} ms" if opts.counter_ms > 0 else "off", opts.hold_ms)

    sink = printer(queue) if (args.print or args.diag) else mqtt_publisher(modules, queue)
    tasks = [asyncio.create_task(m.run()) for m in modules.values()]
    tasks.append(asyncio.create_task(sink))
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        if args.diag:
            print()
            for mid, mod in modules.items():
                print(mod.stats.report(mid, opts.poll_ms))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--options", default=os.getenv("M31_OPTIONS", "/data/options.json"),
                    help="add-on options file (default /data/options.json)")
    ap.add_argument("--host", action="append",
                    help="M31 address; repeat for more hosts (overrides --options)")
    ap.add_argument("--poll-ms", dest="poll_ms", type=int)
    ap.add_argument("--counter-ms", dest="counter_ms", type=int)
    ap.add_argument("--hold-ms", dest="hold_ms", type=int)
    ap.add_argument("--print", action="store_true", help="print to the terminal, no MQTT")
    ap.add_argument("--diag", action="store_true", help="--print plus a timing report on Ctrl-C")
    ap.add_argument("--set-filter", type=int, metavar="N", help="write DI filter (1-16), exit")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(amain(args))


if __name__ == "__main__":
    main()
