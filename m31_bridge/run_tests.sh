#!/bin/sh
# All suites run against fake M31 units -- no hardware and no MQTT broker needed.
set -e
cd "$(dirname "$0")"
python3 -I tests/test_bridge.py
python3 -I tests/test_mqtt.py
