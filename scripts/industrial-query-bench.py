#!/usr/bin/env python3
"""Read-only comparison on isolated fixtures produced by industrial-storage-bench.py --keep.

Copies each fixture's data before starting the engine, compares expected samples
and time buckets against deterministic source values, and runs Mini baseline,
candidate, candidate, baseline, then InfluxDB. No production paths/servers.
"""
import argparse
import importlib.util
import math
import json
import pathlib
import shutil
import statistics
import tempfile
from collections import defaultdict
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("industrial_storage", pathlib.Path(__file__).with_name("industrial-storage-bench.py"))
b = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b)


def scenarios(samples, window_shift=0):
    mid = samples // 2 + window_shift
    lo = b.ORIGIN + (mid - 10) * b.INTERVAL
    hi = b.ORIGIN + (mid + 10) * b.INTERVAL
    # Use exact inclusive/exclusive bounds, including jittered neighboring sweeps.
    window = f"time >= {lo} AND time < {hi}"
    expected_full = b.expected_series(1235, samples)
    expected_narrow = [(t, v) for t, v in b.expected_series(800, samples) if lo <= t < hi]
    cases = []
    for name, sensor, condition, expected in (
        ("raw_full", 1235, "", expected_full),
        ("raw_narrow", 800, f" AND {window}", expected_narrow),
    ):
        sql = f'SELECT value FROM telemetry WHERE sensor=\'s{sensor:04d}\'{condition} ORDER BY time ASC'
        def check(series, expected=expected):
            assert [(r["time"], float(r["value"])) for r in b.rows(series)] == expected
        cases.append((name, sql, check))

    def group_case(name, sensor_ids, condition, start, stop, step, tag):
        expected = defaultdict(list)
        ticks = range(max(0, (start - b.ORIGIN)//b.INTERVAL-1), min(samples, (stop-b.ORIGIN)//b.INTERVAL+2))
        for sid in sensor_ids:
            for tick in ticks:
                p = b.sample(sid, tick)
                if p is None or not start <= p[0] < stop:
                    continue
                key = f"s{sid:04d}" if tag == "sensor" else (f"u{sid//100:02d}" if tag == "station" else "")
                expected[key, p[0]//step*step].append(float(p[1]))
        sql = (f'SELECT count(value) AS c,mean(value) AS a,min(value) AS n,max(value) AS x,sum(value) AS s '
               f'FROM telemetry WHERE time >= {start} AND time < {stop}{condition} '
               f'GROUP BY time({step}ns){"," + tag if tag else ""} fill(none)')
        def check(series):
            actual = {}
            for part in series:
                key = part.get("tags", {}).get(tag, "") if tag else ""
                for row in part["values"]:
                    r = dict(zip(part["columns"],row))
                    actual[key, r["time"]] = r
            assert actual.keys() == expected.keys(), (name, len(actual), len(expected))
            for key, v in expected.items():
                r = actual[key]
                assert r["c"] == len(v) and r["n"] == min(v) and r["x"] == max(v), (name, key, r)
                assert math.isclose(r["s"], math.fsum(v), rel_tol=1e-11, abs_tol=1e-10), (name, key, r)
                assert math.isclose(r["a"], statistics.mean(v), rel_tol=1e-11, abs_tol=1e-10), (name, key, r)
        cases.append((name, sql, check))

    group_case("time_single_series", [1235], " AND sensor='s1235'", b.ORIGIN-1_000_000_000,
               b.ORIGIN+samples*b.INTERVAL, 15*b.INTERVAL, "")
    group_case("time_16_series", range(800,816), " AND sensor =~ /^s080[0-9]$|^s081[0-5]$/",
               b.ORIGIN-1_000_000_000, b.ORIGIN+samples*b.INTERVAL, 60*b.INTERVAL, "sensor")
    group_case("time_all_2000", range(b.SERIES), "", lo, hi, 5*b.INTERVAL, "")
    group_case("time_station_2000", range(b.SERIES), "", lo, hi, 5*b.INTERVAL, "station")
    return cases


def run(args, engine, binary, fixture, cases, label):
    # Bench inputs must be generated isolated work directories, never an arbitrary database.
    if not fixture.name.startswith("industrial-bench-") or not (fixture / "server.log").is_file():
        raise ValueError("expected an industrial-storage-bench.py --keep fixture")
    with tempfile.TemporaryDirectory(prefix="query-bench-", dir=args.work_root) as temp:
        root = pathlib.Path(temp)
        shutil.copytree(fixture / "data", root / "data", copy_function=shutil.copy2)
        server = b.Server(SimpleNamespace(engine=engine, binary=binary, dotnet=args.dotnet, durability="sync"), root)
        result = {}
        try:
            server.start()
            for name, sql, check in cases:
                for _ in range(args.warmups):
                    data, _ = server.query(sql); check(data)
                durations = []
                for _ in range(args.iterations):
                    data, elapsed = server.query(sql); check(data); durations.append(elapsed)
                result[name] = durations
                print(label, name, b.percentiles(durations), flush=True)
        finally:
            server.stop()
        return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "influx", "dotnet", "mini-fixture", "influx-fixture", "work-root", "output"):
        p.add_argument("--"+name, type=pathlib.Path, required=True)
    p.add_argument("--samples", type=int, default=6500)
    p.add_argument("--warmups", type=int, default=3)
    p.add_argument("--iterations", type=int, default=7)
    a = p.parse_args()
    for key in ("baseline", "candidate", "influx", "dotnet", "mini_fixture", "influx_fixture", "work_root"):
        setattr(a, key, getattr(a,key).resolve(strict=True))
    if a.samples < 50 or a.warmups < 1 or a.iterations < 1: p.error("invalid benchmark sizes")
    cases = scenarios(a.samples)
    measured = defaultdict(lambda: defaultdict(list))
    for label in ("baseline", "candidate", "candidate", "baseline", "influx"):
        engine = "influx" if label == "influx" else "mini"
        for name, durations in run(a, engine, getattr(a,label), a.influx_fixture if engine=="influx" else a.mini_fixture, cases, label).items():
            measured[label][name].extend(durations)
    results = {label: {name: {"iterations":len(values), **b.percentiles(values)} for name,values in queries.items()} for label,queries in measured.items()}
    a.output.write_text(json.dumps(results,indent=2)+"\n")
    print(json.dumps(results,indent=2))


if __name__ == "__main__":
    main()
