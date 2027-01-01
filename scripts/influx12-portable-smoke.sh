#!/usr/bin/env bash
# Exercises the offline CLI against a real portable backup created by InfluxDB 1.12.
set -euo pipefail

influxd=$(realpath "${1:?Path to InfluxDB 1.12 influxd}")
inspect=$(realpath "${2:?Path to InfluxDB 1.12 influx_inspect}")
cli=$(realpath -m "${3:-MiniInflux.Cli/bin/Release/net10.0/miniinfluxctl.dll}")
server=$(realpath -m "${4:-MiniInflux/bin/Release/net10.0/MiniInflux.dll}")
tmp=$(mktemp -d "${TMPDIR:-/tmp}/mini-influx-portable.XXXXXXXX")
src_pid=
mini_pid=

cleanup() {
    local status=$?
    trap - EXIT
    if [[ -n $src_pid ]]; then kill "$src_pid" 2>/dev/null || true; wait "$src_pid" 2>/dev/null || true; fi
    if [[ -n $mini_pid ]]; then kill "$mini_pid" 2>/dev/null || true; wait "$mini_pid" 2>/dev/null || true; fi
    if ((status != 0)); then
        for log in "$tmp/source.log" "$tmp/mini.log"; do
            if [[ -f $log ]]; then tail -60 "$log" >&2; fi
        done
    fi
    if [[ ${KEEP_FIXTURE:-0} == 1 ]]; then echo "Fixture: $tmp"; else rm -rf "$tmp"; fi
    exit "$status"
}
trap cleanup EXIT

source_port=${INFLUX12_SOURCE_PORT:-28186}
backup_port=${INFLUX12_BACKUP_PORT:-28188}
mini_port=${MINI12_TARGET_PORT:-28286}

export INFLUXDB_META_DIR="$tmp/source/meta"
export INFLUXDB_DATA_DIR="$tmp/source/data"
export INFLUXDB_DATA_WAL_DIR="$tmp/source/wal"
export INFLUXDB_HTTP_BIND_ADDRESS="127.0.0.1:$source_port"
export INFLUXDB_BIND_ADDRESS="127.0.0.1:$backup_port"
export INFLUXDB_REPORTING_DISABLED=true
export INFLUXDB_MONITOR_STORE_ENABLED=false
"$influxd" >"$tmp/source.log" 2>&1 &
src_pid=$!

wait_ready() {
    local url=$1
    for ((i=0; i<60; i++)); do
        if curl -fsS --max-time 1 "$url" >/dev/null 2>&1; then return; fi
        sleep .25
    done
    echo "Timed out: $url" >&2
    return 1
}

source_url="http://127.0.0.1:$source_port"
wait_ready "$source_url/ping"
ddl() {
    curl -fsS --max-time 15 -XPOST "$source_url/query?db=plant" --data-urlencode "q=$1" |
        jq -e 'has("results") and all(.results[]; has("error") | not)' >/dev/null
}
ddl 'CREATE DATABASE plant'
ddl 'CREATE RETENTION POLICY archived ON plant DURATION INF REPLICATION 1 DEFAULT'
curl -fsS --max-time 15 "$source_url/write?db=plant&rp=autogen&precision=n" --data-binary @- <<'LP'
pump,host=a,zone=e count=9007199254740993i,ratio=2.0,ok=true,msg="on\\path\"ok" 1764762000000000123
pump,host=a,zone=e count=99i 1764762000000000124
pump,host=b,zone=e count=-3i 1764762000000000125
pump,host=b\,zone\=e count=18i 1764762000000000125
LP
curl -fsS --max-time 15 "$source_url/write?db=plant&rp=archived&precision=n" --data-binary \
    'pump,host=c,zone=w count=7i 1764762000000000126'

ddl 'CREATE DATABASE auxiliary'
curl -fsS --max-time 15 "$source_url/write?db=auxiliary&precision=n" --data-binary \
    'fan count=88i 1764762000000000126'

# Force many L0 segments within one target shard. The release used to publish these unchanged.
python3 - <<'PYDATA' | curl -fsS --max-time 60 "$source_url/write?db=plant&rp=autogen&precision=n" --data-binary @-
for i in range(140000):
    print(f"bulk,host=b v={i}i {1764762001000000000 + i * 1000}")
PYDATA

# A first snapshot creates a TSM file. The subsequent deletion must survive in the backup.
"$influxd" backup -portable -host "127.0.0.1:$backup_port" -db plant "$tmp/pre-delete"
ddl 'DELETE FROM "autogen"."pump" WHERE time = 1764762000000000124'
"$influxd" backup -portable -host "127.0.0.1:$backup_port" "$tmp/portable"
for shard in "$tmp/portable/"*.tar.gz; do tar -tzf "$shard"; done >"$tmp/backup-files.txt"
grep -q '\.tombstone$' "$tmp/backup-files.txt"
kill "$src_pid"
wait "$src_pid"
src_pid=
(cd "$tmp/portable"; sha256sum -- *) >"$tmp/backup-before.sha256"
if [[ ${FIXTURE_ONLY:-0} == 1 ]]; then exit 0; fi

run_cli() {
    case "$cli" in
        *.dll) dotnet "$cli" "$@" ;;
        *) "$cli" "$@" ;;
    esac
}

run_cli import influxdb-portable --path "$tmp/portable" --data "$tmp/target" --influx-inspect "$inspect" --dry-run
test ! -d "$tmp/target" || test -z "$(ls -A "$tmp/target")"
run_cli import influxdb-portable --path "$tmp/portable" --data "$tmp/target" --influx-inspect "$inspect"
# The unfiltered import includes both databases; --db selects both RPs from just plant.
test -d "$tmp/target/db/auxiliary"
run_cli import influxdb-portable --path "$tmp/portable" --db plant --data "$tmp/plant-only" \
    --influx-inspect "$inspect" --flush-threshold 4096 --storage-compaction-block-points 1024 --format json \
    >"$tmp/import-result.json" 2>"$tmp/import-progress.log"
jq -e '.Database == "plant" and .Shards == 2 and .DryRun == false' "$tmp/import-result.json" >/dev/null
grep -F 'phase=shard_complete source_shards=2/2 (100.0%)' "$tmp/import-progress.log"
grep -F 'phase=repack ' "$tmp/import-progress.log"
grep -F 'phase=publish ' "$tmp/import-progress.log"
grep -F 'phase=complete ' "$tmp/import-progress.log"
cat "$tmp/import-progress.log"
test -d "$tmp/plant-only/db/plant/archived"
test ! -e "$tmp/plant-only/db/auxiliary"
segments=$(find "$tmp/plant-only/db/plant/autogen" -name '*.seg' -type f | wc -l)
if ((segments > 4)); then
    echo "Import left too many segments in the tiny-file fixture: $segments" >&2
    exit 1
fi
echo "Compacted bulk import: $segments autogen segments"
# The standalone CLI must work from imported data with no InfluxDB executable or source backup
# argument, leave every source file unchanged, and create a bootable new destination.
(cd "$tmp/plant-only"; find . -type f -print0 | sort -z | xargs -0 sha256sum) > "$tmp/import-before.sha256"
run_cli repack --data "$tmp/plant-only" --output "$tmp/repacked" --db plant --target-mib 256 --query-block-points 512 --format json |
    jq -e '.Command == "repack" and .FilesAfter <= .FilesBefore and .QueryBlockPoints == 512' >/dev/null
run_cli inspect storage --data "$tmp/plant-only" --format json |
    jq -e '.RegisteredSegmentFiles == .SegmentFiles and .UnregisteredSegmentFiles == 0 and
        .FieldSamples >= 140000 and
        .SegmentBytes == (.TimestampPayloadBytes + .ValuePayloadBytes + .BlockHeaderBytes + .FooterBytes + .FileFramingBytes)' >/dev/null
(cd "$tmp/plant-only"; sha256sum -c "$tmp/import-before.sha256")

if run_cli import influxdb-portable --path "$tmp/portable" --db missing --data "$tmp/missing" --influx-inspect "$inspect"; then
    echo 'Importer accepted a database missing from the manifest' >&2
    exit 1
fi
test ! -e "$tmp/missing"
# A missing shard from another database must not block a filtered import.
cp -a "$tmp/portable" "$tmp/filtered"
unselected=$(jq -r '.files[] | select(.database == "auxiliary") | .fileName' "$tmp/filtered/"*.manifest)
test -n "$unselected"
rm -- "$tmp/filtered/$unselected"
run_cli import influxdb-portable --path "$tmp/filtered" --db plant --data "$tmp/dry-filtered" \
    --influx-inspect "$inspect" --dry-run
test ! -e "$tmp/dry-filtered"
(cd "$tmp/portable"; sha256sum --check "$tmp/backup-before.sha256")
if run_cli import influxdb-portable --path "$tmp/portable" --data "$tmp/target" --influx-inspect "$inspect"; then
    echo 'Importer overwrote an existing target' >&2
    exit 1
fi

# A broken shard must be rejected without publishing a partial destination.
cp -a "$tmp/portable" "$tmp/corrupt"
for shard in "$tmp/corrupt/"*.s2.tar.gz; do truncate -s 8 "$shard"; done
if run_cli import influxdb-portable --path "$tmp/corrupt" --data "$tmp/rejected" --influx-inspect "$inspect"; then
    echo 'Importer accepted a truncated shard' >&2
    exit 1
fi
test ! -d "$tmp/rejected" || test -z "$(ls -A "$tmp/rejected")"

DOTNET_ENVIRONMENT=Development MINI_INFLUX_DATA="$tmp/repacked" \
    Http__BindAddress="127.0.0.1:$mini_port" dotnet "$server" >"$tmp/mini.log" 2>&1 &
mini_pid=$!
wait_ready "http://127.0.0.1:$mini_port/health"

python3 - "$mini_port" <<'PY'
import json
import sys
from urllib.parse import urlencode
from urllib.request import urlopen

def query(q):
    url = f"http://127.0.0.1:{sys.argv[1]}/query?" + urlencode(dict(db="plant", epoch="ns", q=q))
    with urlopen(url, timeout=10) as response:
        result = json.load(response)["results"][0]
    assert "error" not in result, result
    return result.get("series", [])

by_host = {}
for series in query('SELECT * FROM "autogen"."pump" GROUP BY *'):
    tags = series["tags"]
    if tags["host"] == "b,zone=e":
        assert tags == {"host": "b,zone=e"}, tags
    else:
        assert tags["zone"] == "e", tags
    by_host[tags["host"]] = [dict(zip(series["columns"], row)) for row in series["values"]]
assert by_host == {
    "a": [{"time": 1764762000000000123, "count": 9007199254740993, "ratio": 2.0, "ok": True, "msg": 'on\\path"ok'}],
    "b": [{"time": 1764762000000000125, "count": -3, "ratio": None, "ok": None, "msg": None}],
    "b,zone=e": [{"time": 1764762000000000125, "count": 18, "ratio": None, "ok": None, "msg": None}],
}, by_host
other = query('SELECT count FROM "archived"."pump" GROUP BY *')
assert len(other) == 1 and other[0]["tags"] == {"host":"c", "zone":"w"} and other[0]["values"] == [[1764762000000000126,7]], other
from urllib.request import Request
write = Request(f"http://127.0.0.1:{sys.argv[1]}/write?db=plant&precision=ns",
    data=b"pump,host=c,zone=w count=8i 1764762000000000127")
with urlopen(write, timeout=10) as response:
    assert response.status == 204
default = query("SELECT count FROM pump GROUP BY *")
assert len(default) == 1 and default[0]["values"] == [[1764762000000000126,7], [1764762000000000127,8]], default
bulk_start = 1764762001000000000
for chunk in range(0, 140000, 35000):
    lo, hi = bulk_start + chunk * 1000, bulk_start + (chunk + 35000) * 1000
    bulk = query(f'SELECT v FROM "autogen"."bulk" WHERE time >= {lo} AND time < {hi} GROUP BY *')
    assert len(bulk) == 1 and bulk[0]["tags"] == {"host": "b"}, (chunk, len(bulk))
    assert bulk[0]["values"] == [[bulk_start + i * 1000, i] for i in range(chunk, chunk + 35000)], chunk
# The shorter-block layout must still choose the newest rows rather than the
# first physical block, and LIMIT cannot pull timestamps outside the window.
lo, hi = bulk_start + 65001 * 1000, bulk_start + 66002 * 1000
descending = query(f'SELECT v FROM "autogen"."bulk" WHERE host=\'b\' AND time >= {lo} AND time < {hi} ORDER BY time DESC LIMIT 3')
assert [(r["time"], r["v"]) for part in descending for row in part["values"]
        for r in [dict(zip(part["columns"], row))]] == [
    (bulk_start + i * 1000, i) for i in (66001, 66000, 65999)], descending
ascending = query(f'SELECT v FROM "autogen"."bulk" WHERE host=\'b\' AND time >= {lo} AND time < {hi} ORDER BY time ASC LIMIT 3')
# The normal non-grouped response may include a host column; compare by names.
assert [dict(zip(part["columns"], row))["v"] for part in ascending for row in part["values"]] == [65001, 65002, 65003], ascending
schema = dict(query('SHOW FIELD KEYS FROM pump')[0]["values"])
assert schema == {"count":"integer", "ratio":"float", "ok":"boolean", "msg":"string"}, schema
PY
echo 'InfluxDB 1.12 portable backup: offline import, original file checksums, deletion, RP, tags, timestamps, and types verified.'
