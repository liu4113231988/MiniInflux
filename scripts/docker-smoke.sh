#!/usr/bin/env bash
set -euo pipefail

image=${1:-miniinflux:ci}
name="miniinflux-smoke-$$"
tls_name="${name}-tls"
volume="${name}-data"
certs=$(mktemp -d)
export Auth__Password
Auth__Password=$(openssl rand -hex 24)
cleanup() {
    docker rm -f "$name" "$tls_name" >/dev/null 2>&1 || true
    docker volume rm "$volume" >/dev/null 2>&1 || true
    rm -rf "$certs"
}
trap cleanup EXIT

wait_probe() {
    local container=$1
    for ((attempt=0; attempt<60; attempt++)); do
        if [[ $(docker inspect --format "{{.State.Health.Status}}" "$container") == healthy ]]; then return; fi
        sleep 1
    done
    docker logs "$container" >&2
    return 1
}

docker run -d --name "$name" -p 127.0.0.1::8086 -v "$volume:/app/data" \
    -e Auth__Enabled=true -e Auth__Password -e Wal__SyncOnWrite=true \
    -e Data__BackupDir=/app/data/backups "$image"
wait_probe "$name"
url="http://$(docker port "$name" 8086/tcp)"
client() { curl -fsS --max-time 15 -u "admin:$Auth__Password" "$@"; }
query() { client -G "$url/query" --data-urlencode db=smoke --data-urlencode epoch=ns --data-urlencode "q=$1"; }
ts=1764762000000000123
expect_point() {
    query 'SELECT value FROM m GROUP BY *' | python3 -c '
import json, sys
series = json.load(sys.stdin)["results"][0]["series"][0]
assert series["tags"] == {"host": "a"}, series
assert series["values"] == [[int(sys.argv[1]), 42]], series' "$ts"
}
write() { client "$url/write?db=smoke&precision=n" --data-binary "m,host=a value=${1}i ${ts}"; }

echo "Checking WAL recovery after forced termination"
write 42
docker kill "$name" >/dev/null
docker start "$name" >/dev/null
wait_probe "$name"
# Ephemeral host port may differ after restart.
url="http://$(docker port "$name" 8086/tcp)"
expect_point
# v1 query errors can be HTTP 200 with results[].error, or a non-2xx error response.
curl -sS --max-time 15 -u "admin:$Auth__Password" -G "$url/query" \
    --data-urlencode db=smoke --data-urlencode 'q=SELECT meen(value) FROM m' \
    | jq -e '(.error // .results[0].error) | contains("unsupported SELECT function: meen")'

echo "Checking backup and restore in a named volume"
client -XPOST "$url/admin/backup?path=initial" >/dev/null
write 99
client -XPOST "$url/admin/restore?path=initial" >/dev/null
docker restart "$name" >/dev/null
wait_probe "$name"
url="http://$(docker port "$name" 8086/tcp)"
expect_point

echo "Checking Native AOT EXPLAIN ANALYZE diagnostics"
query 'EXPLAIN ANALYZE SELECT sum(value),count(value) FROM m GROUP BY time(1s),host fill(none)' |
    jq -e '.results[0].series[0].values | map({key: .[0], value: .[1]}) | from_entries |
        (has("error") | not) and (.duration_ms >= 0) and
        (.projected_read_ms >= 0) and (.column_decode_ms >= 0) and
        (.timestamp_memo_hits >= 0) and (.value_memo_hits >= 0)'

echo "Checking TLS health on a custom port"
cert_password=$(openssl rand -hex 16)
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
    -keyout "$certs/key.pem" -out "$certs/cert.pem" >/dev/null 2>&1
openssl pkcs12 -export -out "$certs/cert.pfx" -inkey "$certs/key.pem" -in "$certs/cert.pem" \
    -passout "pass:$cert_password"
chmod 755 "$certs"
chmod 644 "$certs/cert.pfx"
docker run -d --name "$tls_name" -p 127.0.0.1::9443 -v "$certs/cert.pfx:/run/miniinflux.pfx:ro" \
    -e Auth__Enabled=true -e Auth__Password -e Tls__Enabled=true -e Tls__Port=9443 \
    -e Tls__CertPath=/run/miniinflux.pfx -e "Tls__Password=$cert_password" "$image"
wait_probe "$tls_name"
curl -kfsS --max-time 15 "https://$(docker port "$tls_name" 9443/tcp)/health" \
    | jq -e '(.status // .Status) == "pass"'
