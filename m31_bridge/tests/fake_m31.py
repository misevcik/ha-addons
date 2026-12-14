"""A fake Ebyte M31 on localhost, for tests without hardware.

Behaves like the real unit as measured on 11. 12. 2026: reading more inputs
than exist, or any input while the internal bus is down, answers exception 2
(illegal address); edge counters count rising edges and clear on read.
"""

from __future__ import annotations

import asyncio
import struct


class FakeM31:
    def __init__(self, di_count: int = 80, model: str = "M31-AXXXA000G-U") -> None:
        self.di_count = di_count
        self.levels = [False] * di_count
        self.counters = [0] * di_count
        self.bus_up = True
        self.model = model
        self.counter_order = 0
        self.counter_manual = False
        self.requests = 0
        self.server: asyncio.base_events.Server | None = None
        self.port = 0
        self.writes: list[tuple[int, int]] = []
        self.clients: set[asyncio.StreamWriter] = set()

    # --- test controls -------------------------------------------------------
    def set(self, ch: int, level: bool) -> None:
        """Change input ch (1-based) like a real button would."""
        i = ch - 1
        if level and not self.levels[i]:
            self.counters[i] += 1
        self.levels[i] = level

    def tap_between_polls(self, ch: int, times: int = 1) -> None:
        """A press so short that polling never sees the input high."""
        self.counters[ch - 1] += times

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        for w in list(self.clients):     # like pulling the cable: drop live connections too
            w.close()
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None

    # --- protocol ------------------------------------------------------------
    def _regs(self, addr: int, count: int) -> list[int] | None:
        if addr == 0x0C20:
            raw = self.model.encode().ljust(24, b"\0")
            return list(struct.unpack(">12H", raw))[:count]
        if addr == 0x0C2C:
            return list(struct.unpack(">8H", b"9232-0-13".ljust(16, b"\0")))[:count]
        if addr == 0x0C34:
            return [self.counter_order]
        if addr == 0x2710:
            return [1 if self.counter_manual else 0]
        if 0x2CEC <= addr and (addr - 0x2CEC) % 2 == 0 and count % 2 == 0:
            first = (addr - 0x2CEC) // 2
            n = count // 2
            if first + n > self.di_count:
                return None
            out = []
            for i in range(first, first + n):
                v = self.counters[i]
                hi, lo = v >> 16, v & 0xFFFF
                out += [lo, hi] if self.counter_order == 2 else [hi, lo]
                if not self.counter_manual:
                    self.counters[i] = 0
            return out
        return None

    def _handle(self, fc: int, data: bytes) -> bytes:
        if fc == 0x02:
            addr, count = struct.unpack(">HH", data[:4])
            if not self.bus_up or addr + count > self.di_count or count == 0:
                return bytes([fc | 0x80, 0x02])
            bits = self.levels[addr:addr + count]
            raw = bytearray((count + 7) // 8)
            for i, b in enumerate(bits):
                if b:
                    raw[i // 8] |= 1 << (i % 8)
            return bytes([fc, len(raw)]) + bytes(raw)
        if fc == 0x03:
            addr, count = struct.unpack(">HH", data[:4])
            if count > 125:
                return b""        # the real unit just does not answer
            regs = self._regs(addr, count)
            if regs is None:
                return bytes([fc | 0x80, 0x02])
            return bytes([fc, 2 * len(regs)]) + struct.pack(f">{len(regs)}H", *regs)
        if fc == 0x06:
            addr, value = struct.unpack(">HH", data[:4])
            self.writes.append((addr, value))
            return bytes([fc]) + data[:4]
        return bytes([fc | 0x80, 0x01])

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.clients.add(writer)
        try:
            while True:
                head = await reader.readexactly(7)
                txid, _proto, length, unit = struct.unpack(">HHHB", head)
                pdu = await reader.readexactly(length - 1)
                self.requests += 1
                resp = self._handle(pdu[0], pdu[1:])
                if not resp:
                    continue
                writer.write(struct.pack(">HHHB", txid, 0, len(resp) + 1, unit) + resp)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.clients.discard(writer)
            writer.close()
