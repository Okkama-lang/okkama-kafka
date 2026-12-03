#!/usr/bin/env bash
# Runs inside the container: formats the log directory once (with the SCRAM
# users) and starts the broker.
set -euo pipefail
CONFIG=/tmp/server.properties
sed "s/@PASSWORD@/$KAFKA_TEST_PASSWORD/g" /etc/okkama-kafka/server.properties > "$CONFIG"
if [[ ! -f /tmp/kraft-logs/meta.properties ]]; then
    /opt/kafka/bin/kafka-storage.sh format -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c "$CONFIG" \
        --add-scram "SCRAM-SHA-256=[name=okkama,password=$KAFKA_TEST_PASSWORD]" \
        --add-scram "SCRAM-SHA-512=[name=okkama,password=$KAFKA_TEST_PASSWORD]" \
        --add-scram "SCRAM-SHA-512=[name=reader,password=$KAFKA_TEST_PASSWORD]" >/dev/null
fi
exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
