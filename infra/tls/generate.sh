#!/usr/bin/env bash
# Generates a throwaway CA and server certificate for the TLS integration
# service (docker compose --profile it). Test-only material; never reuse it.
set -euo pipefail
out="$(dirname "$0")/out"
mkdir -p "$out"
cd "$out"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=cdp-test-ca" \
  -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
  -keyout server.key -out server.csr 2>/dev/null
printf "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:127.0.0.2\nextendedKeyUsage=serverAuth\n" > san.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 \
  -extfile san.ext -out server.crt 2>/dev/null
# Kafka reads a PEM keystore: the key, then the certificate.
cat server.key server.crt > kafka-keystore.pem
chmod 644 ca.pem server.crt server.key kafka-keystore.pem
rm -f server.csr san.ext ca.srl
echo "wrote $out/{ca.pem,server.crt,server.key,kafka-keystore.pem}"
