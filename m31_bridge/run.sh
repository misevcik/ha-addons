#!/usr/bin/with-contenv bashio
set -e

# The broker address and login come from the Mosquitto add-on via the
# Supervisor, so they are never duplicated in this add-on's options.
if bashio::services.available "mqtt"; then
    export MQTT_HOST="$(bashio::services mqtt 'host')"
    export MQTT_PORT="$(bashio::services mqtt 'port')"
    export MQTT_USER="$(bashio::services mqtt 'username')"
    export MQTT_PASS="$(bashio::services mqtt 'password')"
    bashio::log.info "MQTT broker: ${MQTT_HOST}:${MQTT_PORT}"
else
    bashio::exit.nok "Chýba MQTT – nainštaluj doplnok Mosquitto broker"
fi

ARGS=""
if [ "$(bashio::config 'log_level')" = "debug" ]; then ARGS="-v"; fi

exec python3 /opt/m31_bridge.py --options /data/options.json ${ARGS}
