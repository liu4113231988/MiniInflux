#!/usr/bin/env python3
"""Linux/POSIX isolated HTTP/steady storage comparison for 2,000 industrial time series.

Example:
 python3 scripts/industrial-storage-bench.py --engine influx --binary /path/to/influxd --output /tmp/influx-result.json
 python3 scripts/industrial-storage-bench.py --engine mini --binary /path/to/MiniInflux.dll --dotnet /path/to/dotnet --output /tmp/mini-result.json

Both engines must use the same --samples, --batch-samples and --durability. Output
includes actual uncompressed line-protocol bytes, not an asserted 1 GiB on disk.
Use --work-root on a real data volume to avoid accidentally benchmarking tmpfs.
No production services/paths are accepted: this script starts its own server and
creates a new data directory. Each run deletes only that directory unless --keep.
One Measurement (telemetry) with --series distinct sensor-tag series (default 2,000), each
with a single float field. Six deterministic patterns and minute timestamps;
jitter signals include sparse missing samples. Default 6,500 sweeps produce
about 1 GiB logical LP. A duplicate first sweep warms both write paths before
the measured traffic. Sync mode sets MiniInflux SyncOnWrite=true and InfluxDB
WAL fsync delay=0s. Their implementations are not claimed identical.
InfluxDB cold cache/full compaction timers are shortened solely to observe a
converged footprint; query timings are not OS-cache-cold tests.
"""
import argparse
import hashlib
import http.client
import json
import math
import os
import pathlib
import signal
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse

SERIES = 2000
ORIGIN = 1764547200000000000
INTERVAL = 60_000_000_000
KINDS = ["constant", "quantized", "smooth", "step", "noise", "jitter"]
DB = "industrial"
PREFIXES = []

def configure_series(series):
    """Use independent deterministic sensors while preserving the original fixture at 2000."""
    global SERIES, PREFIXES
    if not 2000 <= series <= 10000:
        raise ValueError("series must be 2000..10000")
    SERIES = series
    PREFIXES = [
        f"telemetry,sensor=s{s:04d},station=u{s // 100:02d},kind={KINDS[s % 6]} value=".encode()
        for s in range(SERIES)
    ]

configure_series(SERIES)


def sample(s, tick):
    kind = s % 6
    if kind == 5 and (tick + s) % 37 == 0:
        return None
    ts = ORIGIN + tick * INTERVAL
    if kind == 5:
        ts += ((tick * 17 + s * 13) % 101 - 50) * 1_000_000
    if kind == 0:
        v = str(20 + s % 21) + ".0"
    elif kind in (1, 5):
        v = f"{50 + 10 * math.sin(tick / 240 + (s % 16) / 5):.2f}"
    elif kind == 2:
        v = format(50 + 10 * math.sin(tick / 240 + (s % 16) / 5), ".16g")
    elif kind == 3:
        v = str(20 + ((tick // 300 + s) % 5) * 3) + ".0"
    else:
        # Independent deterministic pseudo-random 32-bit sample; no Python hash seed dependence.
        num = ((tick * 2654435761) ^ (s * 2246822519)) & 0xffffffff
        num ^= num >> 16
        num = (num * 0x7feb352d) & 0xffffffff
        num ^= num >> 15
        num = (num * 0x846ca68b) & 0xffffffff
        num ^= num >> 16
        v = format(num / 4294967296 * 100, ".16g")
    return ts, v


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def percentiles(values):
    vals = sorted(values)
    return {"p50": statistics.median(vals), "p95": vals[math.ceil(.95 * len(vals)) - 1],
            "p99": vals[math.ceil(.99 * len(vals)) - 1], "max": vals[-1]}


def footprint(path):
    categories = {}
    count = 0
    total = allocated = 0
    for p in path.rglob("*"):
        if not p.is_file() or p.is_symlink():
            continue
        st = p.stat()
        rel = p.relative_to(path)
        cat = rel.parts[0]
        if p.suffix == ".tsm":
            cat = "tsm"
        elif p.suffix == ".seg":
            cat = "segment"
        bucket = categories.setdefault(cat, {"files": 0, "bytes": 0, "allocated_bytes": 0})
        bucket["files"] += 1
        bucket["bytes"] += st.st_size
        bucket["allocated_bytes"] += getattr(st, "st_blocks", (st.st_size + 511) // 512) * 512
        count += 1
        total += st.st_size
        allocated += getattr(st, "st_blocks", (st.st_size + 511) // 512) * 512
    return {"bytes": total, "allocated_bytes": allocated, "files": count, "categories": categories}


class Server:
    def __init__(self, args, root):
        self.args = args
        self.root = root
        self.port = free_port()
        self.proc = None
        self.conn = None
        self.version = None
        self.log = None

    def start(self):
        env = os.environ.copy()
        args = self.args
        data = self.root / "data"
        if args.engine == "mini":
            env.update({"Data__Dir": str(data), "MiniInflux__DataPath": str(data),
                        "Http__BindAddress": f"127.0.0.1:{self.port}",
                        "Http__AuthEnabled": "false", "Auth__Enabled": "false",
                        "Http__LogEnabled": "false", "Logging__Level": "Warning",
                        "Wal__SyncOnWrite": str(args.durability == "sync").lower(),
                        "Wal__Fsync": "true", "Storage__MaxQueryPoints": "100000000" if SERIES > 2000 else "50000000",
                        "Storage__MaxQueryDurationMs": "120000"})
            command = [str(args.binary)]
            if args.binary.suffix == ".dll":
                command = [str(args.dotnet), *command]
        else:
            env.update({"INFLUXDB_META_DIR": str(data / "meta"),
                        "INFLUXDB_DATA_DIR": str(data / "data"),
                        "INFLUXDB_DATA_WAL_DIR": str(data / "wal"),
                        "INFLUXDB_HTTP_BIND_ADDRESS": f"127.0.0.1:{self.port}",
                        "INFLUXDB_BIND_ADDRESS": f"127.0.0.1:{free_port()}",
                        "INFLUXDB_REPORTING_DISABLED": "true",
                        "INFLUXDB_MONITOR_STORE_ENABLED": "false",
                        "INFLUXDB_HTTP_LOG_ENABLED": "false",
                        "INFLUXDB_HTTP_AUTH_ENABLED": "false",
                        "INFLUXDB_DATA_CACHE_SNAPSHOT_WRITE_COLD_DURATION": "1s",
                        "INFLUXDB_DATA_COMPACT_FULL_WRITE_COLD_DURATION": "5s",
                        "INFLUXDB_DATA_WAL_FSYNC_DELAY": "0s" if args.durability == "sync" else "1s",
                        "INFLUXDB_LOGGING_LEVEL": "warn"})
            command = [str(args.binary)]
        self.log = open(self.root / "server.log", "ab")
        start = time.monotonic()
        self.proc = subprocess.Popen(command, env=env, cwd=self.root, stdout=self.log, stderr=subprocess.STDOUT)
        while time.monotonic() - start < 180:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited {self.proc.returncode}")
            try:
                status, _, headers, _ = self.request("GET", "/ping", timeout=1)
                if status in (200, 204):
                    self.version = headers.get("x-influxdb-version", "")
                    return (time.monotonic() - start) * 1000
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(.05)
        raise RuntimeError("server startup timeout")

    def stop(self):
        self.close_http()
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.send_signal(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=180)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
                    raise RuntimeError("server did not stop cleanly")
            self.proc = None
        if self.log:
            self.log.close()
            self.log = None

    def close_http(self):
        if self.conn:
            self.conn.close()
            self.conn = None

    def request(self, method, path, body=None, timeout=180):
        if not self.conn or self.conn.timeout != timeout:
            self.close_http()
            self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        t = time.perf_counter()
        try:
            self.conn.request(method, path, body=body)
            res = self.conn.getresponse()
            data = res.read()
            headers = {k.lower(): v for k, v in res.getheaders()}
            return res.status, data, headers, (time.perf_counter() - t) * 1000
        except BaseException:
            self.close_http()
            raise

    def query(self, q):
        status, body, _, duration = self.request(
            "POST", "/query?" + urllib.parse.urlencode({"db": DB, "epoch": "ns", "q": q}))
        if status != 200:
            raise RuntimeError(f"{q}: HTTP {status} {body[:500]}")
        data = json.loads(body)
        if "error" in data or any("error" in r for r in data.get("results", [])):
            raise RuntimeError(f"{q}: {data}")
        return data["results"][0].get("series", []), duration

    def admin(self, cmd):
        status, body, _, _ = self.request("POST", "/admin/api/maintenance/" + cmd)
        if status != 200:
            raise RuntimeError(f"{cmd}: HTTP {status} {body[:500]}")
        return json.loads(body)


def rows(result):
    all_rows = []
    for series in result:
        columns = series["columns"]
        for row in series.get("values", []):
            all_rows.append(dict(zip(columns, row)))
    return all_rows


def expected_series(sensor, samples, begin=0, end=None):
    out = []
    for tick in range(begin, samples if end is None else min(samples, end)):
        item = sample(sensor, tick)
        if item:
            ts, v = item
            out.append((ts, float(v)))
    return out


def verify_queries(s, samples, points, iterations):
    results = {}
    series, series_ms = s.query('SHOW SERIES FROM "telemetry"')
    keys = rows(series)
    names = {k["key"] for k in keys}
    expected = set()
    for sensor in range(SERIES):
        tags = {"sensor": f"s{sensor:04d}", "station": f"u{sensor // 100:02d}", "kind": KINDS[sensor % 6]}
        expected.add("telemetry," + ",".join(f"{k}={v}" for k, v in sorted(tags.items())))
    # Some implementations return a different tag ordering. Compare canonicalized keys.
    normalized = {",".join([k.split(",")[0], *sorted(k.split(",")[1:])]) for k in names}
    if len(keys) != SERIES or normalized != expected:
        raise RuntimeError(f"SHOW SERIES mismatch: {len(keys)} rows and {len(normalized)} unique keys")
    results["series"] = {"count": len(keys), "first_ms": series_ms}
    mid = samples // 2
    begin = max(0, mid - 10)
    end = min(samples, begin + 20)
    # Windows avoid jitter when chosen sensors are not jitter sensors.
    narrow_sensor = 800
    expected_narrow = expected_series(narrow_sensor, samples, begin, end)
    all_sensor = 1235  # jitter/sparse signal
    expected_full = expected_series(all_sensor, samples)
    expected_window = sum(1 for tick in range(max(0, begin-1),min(samples,end+1)) for sensor in range(SERIES) if (item:= sample(sensor,tick)) is not None and ORIGIN+begin*INTERVAL <= item[0] < ORIGIN+end*INTERVAL)
    queries = [
        ("count_all", 'SELECT count("value") AS "count" FROM "telemetry"', lambda r: int(r[0]["count"]) == points),
        ("raw_narrow", f'SELECT "value" FROM "telemetry" WHERE "sensor"=\'s{narrow_sensor:04d}\' AND time >= {ORIGIN + begin * INTERVAL} AND time < {ORIGIN + end * INTERVAL} ORDER BY time ASC',
         lambda r: [(x["time"], float(x["value"])) for x in r] == expected_narrow),
        ("raw_full_series", f'SELECT "value" FROM "telemetry" WHERE "sensor"=\'s{all_sensor:04d}\' ORDER BY time ASC',
         lambda r: [(x["time"], float(x["value"])) for x in r] == expected_full),
        ("aggregate_series", f'SELECT count("value") AS "count",mean("value") AS "mean",min("value") AS "min",max("value") AS "max" FROM "telemetry" WHERE "sensor"=\'s{all_sensor:04d}\'',
         lambda r: int(r[0]["count"]) == len(expected_full) and math.isclose(r[0]["mean"], statistics.mean(v for t,v in expected_full), rel_tol=1e-12) and r[0]["min"] == min(v for t,v in expected_full) and r[0]["max"] == max(v for t,v in expected_full)),
        ("last_series", f'SELECT last("value") AS "last" FROM "telemetry" WHERE "sensor"=\'s{all_sensor:04d}\'',
         lambda r: (r[0]["time"], float(r[0]["last"])) == expected_full[-1]),
        ("aggregate_window", f'SELECT count("value") AS "count" FROM "telemetry" WHERE time >= {ORIGIN + begin * INTERVAL} AND time < {ORIGIN + end * INTERVAL}',
         lambda r: int(r[0]["count"]) == expected_window),
    ]
    for name, q, check in queries:
        durations = []
        first, duration = s.query(q)
        first_rows = rows(first)
        if not check(first_rows):
            raise RuntimeError(f"query check failed {name}: {str(first_rows[:3])}")
        # First request is the first invocation of this query after restart, not an
        # OS cold-cache measurement. Each warm iteration also checks correctness.
        for _ in range(iterations):
            data, ms = s.query(q)
            if rows(data) != first_rows:
                raise RuntimeError(f"query changed between iterations: {name}")
            durations.append(ms)
        results[name] = {"first_ms": duration, "warm_ms": percentiles(durations), "rows": len(first_rows)}
        print(name, results[name], flush=True)
    return results


def drain(s):
    start = time.monotonic()
    if s.args.engine == "mini":
        s.admin("flush")
        # Wait for in-flight compaction and ask for additional passes until physical files
        # and bytes are stable; a busy background compaction may return zero tasks.
        stable = 0
        prev = None
        for _ in range(40):
            val = s.admin("compact")
            sizes = footprint(s.root / "data")
            seg = sizes["categories"].get("segment", {})
            now = (seg.get("bytes"), seg.get("files"))
            info = {k.lower(): v for k, v in (val.get("compaction") or {}).items()}
            if (prev == now and not info.get("running", True) and info.get("backlogtasks", -1) == 0
                    and val.get("compactionTasksMerged", 0) == 0):
                stable += 1
            else:
                stable = 0
            prev = now
            if stable >= 3:
                break
            time.sleep(1)
        else:
            raise RuntimeError("MiniInflux compaction did not stabilize")
    else:
        # Cache snapshots are configured to become eligible after 1s idle, full
        # cold compaction after 5s; wait for zero WAL bytes and stable TSM.
        stable = 0
        prev = None
        for _ in range(180):
            sizes = footprint(s.root / "data")
            tsm = sizes["categories"].get("tsm", {})
            now = (tsm.get("bytes"), tsm.get("files"))
            wal = sizes["categories"].get("wal", {})
            if prev == now and wal.get("bytes", 0) == 0 and now[1]:
                stable += 1
            else:
                stable = 0
            prev = now
            if stable >= 8:
                break
            time.sleep(1)
        else:
            raise RuntimeError("InfluxDB cache/compaction did not stabilize")
    return time.monotonic() - start


def run(args):
    if args.work_root:
        args.work_root.mkdir(parents=True, exist_ok=True)
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="industrial-bench-", dir=args.work_root))
    s = Server(args, tmp)
    print("fixture", tmp, flush=True)
    try:
        initial_start_ms = s.start()
        s.query("CREATE DATABASE industrial")
        # Warm path in the target database using identical data to overwritten first rows;
        # subsequent writes include all rows. Do not add extra warmup series.
        warm = bytearray()
        for sensor in range(SERIES):
            point = sample(sensor, 0)
            if point:
                ts, v = point
                warm += PREFIXES[sensor] + v.encode() + b" " + str(ts).encode() + b"\n"
        status, body, _, _ = s.request("POST", "/write?db=industrial&precision=ns", warm)
        if status != 204:
            raise RuntimeError(f"warmup HTTP {status}: {body[:200]}")
        n = b = 0
        request_ms = []
        hash_lp = hashlib.sha256()
        began = time.monotonic()
        for base in range(0, args.samples, args.batch_samples):
            payload = bytearray()
            count = 0
            for tick in range(base, min(base + args.batch_samples, args.samples)):
                # For non-jitter series timestamps are identical for a whole sweep.
                ts0 = str(ORIGIN + tick * INTERVAL).encode()
                for sensor in range(SERIES):
                    item = sample(sensor, tick)
                    if item:
                        ts, v = item
                        payload += PREFIXES[sensor] + v.encode() + b" " + (ts0 if sensor % 6 != 5 else str(ts).encode()) + b"\n"
                        count += 1
            status, body, _, duration = s.request("POST", "/write?db=industrial&precision=ns", payload)
            if status != 204:
                raise RuntimeError(f"batch {base}: HTTP {status}: {body[:500]}")
            request_ms.append(duration)
            n += count
            b += len(payload)
            hash_lp.update(payload)
            if base % (100 * args.batch_samples) == 0:
                print(f"write {base}/{args.samples}: {n} points, {b} bytes", flush=True)
        write_s = time.monotonic() - began
        drained_s = drain(s)
        size_at_drain = footprint(s.root / "data")
        print("drained", size_at_drain, drained_s, flush=True)
        s.stop()
        stopped_size = footprint(s.root / "data")
        startup_ms = s.start()
        metrics = verify_queries(s, args.samples, n, args.iterations)
        s.stop()
        return {"engine": args.engine, "version_header": s.version, "binary": str(args.binary),
                "durability": args.durability, "series": SERIES, "samples_per_series_nominal": args.samples,
                "batch_samples": args.batch_samples, "points": n, "logical_lp_bytes": b,
                "logical_lp_sha256": hash_lp.hexdigest(),
                "write_s_including_generation": write_s, "ack_points_per_s_excluding_generation": n / (sum(request_ms)/1000),
                "write_points_per_s_including_generation": n / write_s, "request_ms": percentiles(request_ms),
                "drain_s": drained_s, "write_drain_points_per_s_including_generation": n / (write_s + drained_s),
                "footprint_at_drain": size_at_drain, "footprint_after_stop": stopped_size,
                "empty_startup_ms": initial_start_ms, "restart_startup_ms": startup_ms, "queries": metrics}
    except BaseException:
        log = s.root / "server.log"
        if log.exists():
            with log.open("rb") as f:
                f.seek(max(0, log.stat().st_size-12000))
                print(f.read().decode(errors="replace"), file=sys.stderr)
        raise
    finally:
        try:
            s.stop()
        finally:
            if not args.keep:
                shutil.rmtree(tmp)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--engine", choices=("mini", "influx"), required=True)
    ap.add_argument("--binary", type=pathlib.Path, required=True)
    ap.add_argument("--dotnet", type=pathlib.Path, default=pathlib.Path("dotnet"))
    ap.add_argument("--output", type=pathlib.Path, required=True)
    ap.add_argument("--samples", type=int, default=6500)
    ap.add_argument("--series", type=int, default=2000)
    ap.add_argument("--batch-samples", type=int, default=5)
    ap.add_argument("--iterations", type=int, default=9)
    ap.add_argument("--durability", choices=("sync", "periodic"), default="sync")
    ap.add_argument("--work-root", type=pathlib.Path)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    if os.name != "posix":
        ap.error("POSIX process shutdown required; use the existing PowerShell comparison on Windows")
    if args.samples < 50 or args.batch_samples < 1 or args.iterations < 1:
        ap.error("samples >=50, batch-samples >=1 and iterations >=1 required")
    if not 2000 <= args.series <= 10000 or args.samples > 20000 or args.samples * args.series > 60_000_000 or args.batch_samples > 20:
        ap.error("series 2000..10000, samples <=20000, nominal points <=60M, batch-samples <=20 for safety")
    configure_series(args.series)
    args.binary = args.binary.resolve(strict=True)
    if args.dotnet.parent != pathlib.Path(".") or args.dotnet.exists():
        args.dotnet = args.dotnet.resolve(strict=True)
    if args.work_root:
        args.work_root = args.work_root.resolve()
    result = run(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
