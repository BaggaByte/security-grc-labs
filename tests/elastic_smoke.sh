#!/usr/bin/env bash
# Disposable single-node CI service on loopback. Use synthetic records only.
set -euo pipefail
tls=$(mktemp -d)
openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj /CN=localhost \
  -addext subjectAltName=IP:127.0.0.1 -keyout "$tls/key.pem" -out "$tls/cert.pem"
chmod 755 "$tls"
chmod 644 "$tls/key.pem"
export ELASTIC_PASSWORD=$(openssl rand -hex 24)
echo "::add-mask::$ELASTIC_PASSWORD"
docker run -d --name evidence-ci -p 127.0.0.1:19200:9200 \
  -v "$tls:/usr/share/elasticsearch/config/tls:ro" -e ELASTIC_PASSWORD \
  -e "discovery.type=single-node" -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
  -e xpack.security.enabled=true -e xpack.security.http.ssl.enabled=true \
  -e xpack.security.http.ssl.key=tls/key.pem -e xpack.security.http.ssl.certificate=tls/cert.pem \
  docker.elastic.co/elasticsearch/elasticsearch:8.17.3
export ES_ORIGIN=https://127.0.0.1:19200 ES_CA_FILE="$tls/cert.pem" ES_INDEX=evidence
admin() {
  curl -fsS --max-time 10 --cacert "$ES_CA_FILE" -u "elastic:$ELASTIC_PASSWORD" \
    -H 'Content-Type: application/json' "$@"
}
for attempt in $(seq 1 60); do
  if admin "$ES_ORIGIN/" >/dev/null 2>&1; then break; fi
  sleep 2
done
admin -X PUT "$ES_ORIGIN/evidence/_doc/sample" --data-binary @automation-scripts/sample_evidence.json >/dev/null
ES_API_KEY=$(admin "$ES_ORIGIN/_security/api_key" -d \
  '{"name":"ci","expiration":"10m","role_descriptors":{"reader":{"indices":[{"names":["evidence"],"privileges":["read"]}]}}}' | jq -er .encoded)
echo "::add-mask::$ES_API_KEY"
export ES_API_KEY
run() { python automation-scripts/iso27001_check.py --es-document "$1" --logs "$tls/absent" --as-of 2026-02-19; }
run sample | jq -e '. == {"as_of":"2026-02-19","count":5}'
if run missing; then exit 1; fi
if ES_API_KEY=invalid run sample; then exit 1; fi
