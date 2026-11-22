#!/usr/bin/env bash
# Extrae de los Secrets de Strimzi los certificados que necesita un cliente en el Mac
# (Watcher en Java, kcat) para conectarse al listener externo mTLS de un cluster.
#
# Uso: experiments/scripts/extract-certs.sh <cluster> <kafkauser>      p. ej.: experiments/scripts/extract-certs.sh bss avro-watcher
# Salida: .lab/certs/<cluster>/<kafkauser>/  (ignorado por git; contiene claves privadas)
#   ca.crt, ca.p12, ca.password                 -> confianza en el broker (cluster CA)
#   user.crt, user.key, user.p12, user.password -> identidad del cliente (CN=<kafkauser>)
#   client.properties  -> para clientes Java (Watcher, herramientas de Kafka)
#   kcat.conf          -> para kcat (usa PEM)
#   bootstrap          -> host:puerto del bootstrap externo
set -euo pipefail

CLUSTER="${1:?cluster}"; USER_NAME="${2:?kafkauser}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
OUT="$ROOT/.lab/certs/$CLUSTER/$USER_NAME"
k() { KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" -n "$CLUSTER" "$@"; }
get() { k get secret "$1" -o jsonpath="{.data.${2//./\\.}}" | base64 -d; }

mkdir -p "$OUT"; chmod 700 "$OUT"
for f in ca.crt ca.p12 ca.password; do get "$CLUSTER-cluster-ca-cert" "$f" > "$OUT/$f"; done
for f in user.crt user.key user.p12 user.password; do get "$USER_NAME" "$f" > "$OUT/$f"; done
chmod 600 "$OUT"/*

# Bootstrap externo: lo publica Strimzi en el status del recurso Kafka.
BOOTSTRAP=$(k get kafka "$CLUSTER" -o jsonpath='{.status.listeners[?(@.name=="external")].bootstrapServers}')
echo "$BOOTSTRAP" > "$OUT/bootstrap"

cat > "$OUT/client.properties" <<EOF
bootstrap.servers=$BOOTSTRAP
security.protocol=SSL
ssl.truststore.type=PKCS12
ssl.truststore.location=$OUT/ca.p12
ssl.truststore.password=$(cat "$OUT/ca.password")
ssl.keystore.type=PKCS12
ssl.keystore.location=$OUT/user.p12
ssl.keystore.password=$(cat "$OUT/user.password")
EOF

cat > "$OUT/kcat.conf" <<EOF
bootstrap.servers=$BOOTSTRAP
security.protocol=ssl
ssl.ca.location=$OUT/ca.crt
ssl.certificate.location=$OUT/user.crt
ssl.key.location=$OUT/user.key
EOF
chmod 600 "$OUT/client.properties" "$OUT/kcat.conf"

echo "Certificados de CN=$USER_NAME para '$CLUSTER' en: $OUT"
echo "Bootstrap externo: $BOOTSTRAP"
