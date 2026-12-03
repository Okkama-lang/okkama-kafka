#!/usr/bin/env bash
# Starts Redpanda as a second, Kafka-compatible broker for the plaintext live
# tests (single node, dev container mode) on localhost:39192:
#
#   scripts/redpanda-up.sh
#   KAFKA_TEST_BOOTSTRAP=localhost:39192 KAFKA_TEST_SECURE=none \
#       cargo test --manifest-path core/Cargo.toml --test live
#
# Remove it with: docker rm -f okkama-redpanda-test
set -euo pipefail
IMAGE="${REDPANDA_IMAGE:-redpandadata/redpanda:v26.3.1@sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5}"
NAME="${REDPANDA_CONTAINER:-okkama-redpanda-test}"
if docker container inspect "$NAME" >/dev/null 2>&1; then
    docker start "$NAME" >/dev/null
else
    docker run -d --name "$NAME" -p 127.0.0.1:39192:39192 --memory 1g --cpus 2 "$IMAGE" \
        redpanda start --mode dev-container --smp 1 --memory 512M --overprovisioned \
        --kafka-addr PLAINTEXT://0.0.0.0:39192 --advertise-kafka-addr PLAINTEXT://localhost:39192 >/dev/null
fi
for _ in $(seq 1 60); do
    if docker exec "$NAME" rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true'; then
        break
    fi
    sleep 1
done
# Auto-created topics get 3 partitions, as on the Kafka test broker.
docker exec "$NAME" rpk cluster config set default_topic_partitions 3 >/dev/null
docker exec "$NAME" rpk topic create okkama.live -p 3 >/dev/null 2>&1 || true
echo "Redpanda ($IMAGE) on localhost:39192 (container $NAME)"
