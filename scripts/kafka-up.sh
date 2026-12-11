#!/usr/bin/env bash
# Starts one local Kafka broker for the tests (Docker, KRaft, single node):
#
#   localhost:39092  PLAINTEXT
#   localhost:39093  SASL_SSL (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
#   localhost:39094  SSL
#
# TLS uses the certificates from scripts/test-certs.sh. SASL users `okkama`
# (all rights on topics and groups named secure.*) and `reader` (read only)
# share one test-only password from KAFKA_TEST_PASSWORD; the default below is
# a placeholder for a throwaway local container, not a secret. Topics the
# Okkama tests and the README examples use are created here.
#
#   KAFKA_IMAGE=apache/kafka:4.4.0 scripts/kafka-up.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
IMAGE="${KAFKA_IMAGE:-apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f}"
NAME="${KAFKA_CONTAINER:-okkama-kafka-test}"
PASSWORD="${KAFKA_TEST_PASSWORD:-okkama-test-only}"
"$ROOT/scripts/test-certs.sh" "$ROOT/.test/certs" >/dev/null
if docker container inspect "$NAME" >/dev/null 2>&1; then
    docker start "$NAME" >/dev/null
else
    docker run -d --name "$NAME" \
        -p 127.0.0.1:39092:39092 -p 127.0.0.1:39093:39093 -p 127.0.0.1:39094:39094 \
        --memory 1g --cpus 2 \
        -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" \
        -e KAFKA_TEST_PASSWORD="$PASSWORD" \
        -v "$ROOT/.test/certs:/etc/okkama-certs:ro" \
        -v "$ROOT/tests/kafka:/etc/okkama-kafka:ro" \
        --entrypoint /etc/okkama-kafka/start.sh \
        "$IMAGE" >/dev/null
fi
kafka() { docker exec "$NAME" "/opt/kafka/bin/$1" --bootstrap-server localhost:19092 "${@:2}"; }
for _ in $(seq 1 90); do
    if kafka kafka-topics.sh --list >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
if ! kafka kafka-topics.sh --list >/dev/null 2>&1; then
    echo "Kafka did not start" >&2
    docker logs --tail 40 "$NAME" >&2
    exit 1
fi
topic() { kafka kafka-topics.sh --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 >/dev/null; }
topic quickstart 3
topic orders 3
topic okkama.live 3
topic okkama.group 4
topic okkama.order 1
topic secure.events 2
topic forbidden 1
acl() { kafka kafka-acls.sh "$@" >/dev/null; }
acl --add --allow-principal User:okkama --operation All --topic secure. --resource-pattern-type prefixed
acl --add --allow-principal User:okkama --operation All --group secure. --resource-pattern-type prefixed
acl --add --allow-principal User:reader --operation Read --operation Describe --topic secure. --resource-pattern-type prefixed
acl --add --allow-principal User:reader --operation Read --group secure. --resource-pattern-type prefixed
echo "Kafka ($IMAGE) on localhost:39092 (plaintext), :39093 (SASL_SSL), :39094 (SSL); container $NAME"
