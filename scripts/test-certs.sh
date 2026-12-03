#!/usr/bin/env bash
# Test-only TLS material: a CA, a broker certificate for localhost/127.0.0.1
# signed by it (also as a PEM keystore with key and chain, the form Kafka
# reads), and an unrelated CA for negative verification tests. Generated on
# every machine; never commit the output.
set -euo pipefail
OUT="${1:-$(cd "$(dirname "$0")/.." && pwd)/.test/certs}"
mkdir -p "$OUT"
cd "$OUT"
if [[ -f broker-keystore.pem && -f ca.pem && -f other-ca.pem ]]; then
    echo "certificates exist in $OUT"
    exit 0
fi
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=okkama-kafka test CA" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=unrelated test CA" \
    -keyout other-ca-key.pem -out other-ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout broker-key.pem -out broker.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n' > broker.ext
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
    -extfile broker.ext -out broker-cert.pem 2>/dev/null
# Kafka's PEM keystore: an unencrypted PKCS#8 key followed by the chain.
openssl pkcs8 -topk8 -nocrypt -in broker-key.pem -out broker-key-pk8.pem
cat broker-key-pk8.pem broker-cert.pem ca.pem > broker-keystore.pem
rm -f broker.csr broker.ext ca.srl broker-key-pk8.pem
# The broker runs as uid 1000 (appuser) in the official image.
chmod 644 ./*.pem
echo "certificates written to $OUT"
