#!/usr/bin/env bash
# Create a local CA and one TLS server certificate per Kafka broker.
# The resulting files are intentionally ignored by Git.
set -euo pipefail

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly CA_DIR="$ROOT_DIR/certs/ca"
readonly KAFKA_DIR="$ROOT_DIR/certs/kafka"
readonly STORE_PASSWORD="${KAFKA_SSL_STORE_PASSWORD:?Export KAFKA_SSL_STORE_PASSWORD before running this script}"
readonly DAYS=825

command -v openssl >/dev/null || { echo 'openssl is required.' >&2; exit 1; }

mkdir -p "$CA_DIR" "$KAFKA_DIR"
umask 077

if [[ -e "$CA_DIR/ca.key" || -e "$KAFKA_DIR/kafka1.keystore.p12" ]]; then
  echo "Certificate files already exist. Remove certs/ca and certs/kafka only when intentionally rotating certificates." >&2
  exit 1
fi

completed=false
cleanup_on_failure() {
  if [[ "$completed" != true ]]; then
    rm -f "$CA_DIR/ca.key" "$CA_DIR/ca.crt" "$CA_DIR/ca.srl" \
      "$KAFKA_DIR"/*.key "$KAFKA_DIR"/*.csr "$KAFKA_DIR"/*.crt \
      "$KAFKA_DIR"/*.keystore.p12 "$KAFKA_DIR/kafka.truststore.p12"
  fi
}
trap cleanup_on_failure EXIT

openssl req -x509 -newkey rsa:4096 -sha256 -nodes -days "$DAYS" \
  -keyout "$CA_DIR/ca.key" -out "$CA_DIR/ca.crt" \
  -subj '/CN=kafka-lab-local-ca' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign'

for broker in kafka1 kafka2 kafka3; do
  openssl genrsa -out "$KAFKA_DIR/$broker.key" 2048
  openssl req -new -key "$KAFKA_DIR/$broker.key" -out "$KAFKA_DIR/$broker.csr" \
    -subj "/CN=$broker"

  extension_file="$(mktemp)"
  cat > "$extension_file" <<EOF
basicConstraints=critical,CA:false
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:$broker,DNS:localhost,IP:127.0.0.1
EOF
  openssl x509 -req -sha256 -days "$DAYS" -in "$KAFKA_DIR/$broker.csr" \
    -CA "$CA_DIR/ca.crt" -CAkey "$CA_DIR/ca.key" -CAcreateserial \
    -out "$KAFKA_DIR/$broker.crt" -extfile "$extension_file"
  rm -f "$extension_file"

  openssl pkcs12 -export -name "$broker" \
    -inkey "$KAFKA_DIR/$broker.key" -in "$KAFKA_DIR/$broker.crt" \
    -certfile "$CA_DIR/ca.crt" -out "$KAFKA_DIR/$broker.keystore.p12" \
    -passout "pass:$STORE_PASSWORD"
  rm -f "$KAFKA_DIR/$broker.key" "$KAFKA_DIR/$broker.csr" "$KAFKA_DIR/$broker.crt"
done

# Java/Kafka can load a certificate-only PKCS#12 truststore.  Keeping this in
# OpenSSL avoids adding a host JDK requirement to the lab.
openssl pkcs12 -export -nokeys -in "$CA_DIR/ca.crt" \
  -out "$KAFKA_DIR/kafka.truststore.p12" -passout "pass:$STORE_PASSWORD"

completed=true
echo "Generated CA certificate and Kafka PKCS#12 stores under certs/."
