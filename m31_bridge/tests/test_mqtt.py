#!/usr/bin/env python3
"""MQTT side against a stub aiomqtt client: what Home Assistant would receive."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

PUBLISHED: list[tuple[str, object, bool]] = []


class StubClient:
    def __init__(self, *a, **k) -> None:
        self.will = k.get("will")

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def publish(self, topic, payload=None, retain=False, **k):
        PUBLISHED.append((topic, payload, retain))


stub = types.ModuleType("aiomqtt")
stub.Client = StubClient
stub.Will = lambda topic, payload, retain=False, **k: (topic, payload, retain)
sys.modules["aiomqtt"] = stub

import m31_bridge as m  # noqa: E402
from fake_m31 import FakeM31  # noqa: E402


async def main() -> None:
    fake = FakeM31(80)
    await fake.start()
    opts = m.parse_options({"modules": [{"host": "127.0.0.1", "port": fake.port, "id": "m31_24"}],
                            "poll_ms": 10, "counter_ms": 50})
    queue: asyncio.Queue = asyncio.Queue()
    modules = {c.id: m.Module(c, opts, queue) for c in opts.modules}
    tasks = [asyncio.create_task(x.run()) for x in modules.values()]
    tasks.append(asyncio.create_task(m.mqtt_publisher(modules, queue)))
    await asyncio.sleep(0.3)
    fake.set(5, True)
    await asyncio.sleep(0.1)
    fake.set(5, False)
    fake.tap_between_polls(6)
    await asyncio.sleep(0.2)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await fake.stop()

    topics = {t: (p, r) for t, p, r in PUBLISHED}
    cfg = json.loads(topics["homeassistant/binary_sensor/m31_24_di80/config"][0])
    assert cfg["default_entity_id"] == "binary_sensor.m31_24_di80"
    assert topics["homeassistant/event/m31_24_di1/config"][1] is True       # retained
    assert topics["m31/bridge/status"] == ("online", True)
    assert topics["m31/m31_24/availability"] == ("online", True)
    events = [(t, json.loads(p)) for t, p, r in PUBLISHED if t.endswith("/event")]
    assert ("m31/m31_24/di5/event", {"event_type": "press"}) in events
    assert ("m31/m31_24/di5/event", {"event_type": "release"}) in events
    assert ("m31/m31_24/di6/event", {"event_type": "press", "recovered": True}) in events
    states = [(t, p) for t, p, r in PUBLISHED if t == "m31/m31_24/di5/state"]
    assert ("m31/m31_24/di5/state", "ON") in states and states[-1][1] == "OFF"
    n_cfg = sum(1 for t in topics if t.startswith("homeassistant/"))
    assert n_cfg == 160, n_cfg
    print("ok  MQTT: 160 discovery configs (retained), availability, states, events, recovered flag")


if __name__ == "__main__":
    asyncio.run(main())
