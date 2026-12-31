#!/usr/bin/env python3
"""Compare historical field-block sizes without changing the input dataset.

Requires stopped --keep fixtures from industrial-storage-bench.py (MiniInflux,
InfluxDB). Repack into separate temporary directories. Only the new copies
are started; original segment hashes are checked before/after. Same MiniInflux
binary for all layouts, with one first request and repeated warm queries.
"""
import argparse
import hashlib
import importlib.util
import json
import pathlib
import shutil
import subprocess
import tempfile
from collections import defaultdict
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("industrial_query", pathlib.Path(__file__).with_name("industrial-query-bench.py"))
q = importlib.util.module_from_spec(spec)
spec.loader.exec_module(q)
b = q.b


def hashes(data):
    result = {}
    for path in sorted(data.rglob("*")):
        if path.is_file() and path.suffix in (".seg", ".tsm"):
            with path.open("rb") as handle:
                result[str(path.relative_to(data))] = hashlib.file_digest(handle, "sha256").hexdigest()
    return result


def run(args, engine, binary, data, cases, moving, label):
    with tempfile.TemporaryDirectory(prefix="layout-query-", dir=args.work_root) as tmp:
        root = pathlib.Path(tmp)
        shutil.copytree(data, root / "data")
        source_hash = hashes(data)
        server = b.Server(SimpleNamespace(engine=engine, binary=binary, dotnet=args.dotnet, durability="sync"), root)
        results = {}
        try:
            server.start()
            # Broad 2000-Series aggregation is first after process startup; not OS cold.
            for name, sql, check in cases:
                response, first = server.query(sql)
                check(response)
                for _ in range(args.warmups):
                    response, _ = server.query(sql)
                    check(response)
                timings = []
                for _ in range(args.iterations):
                    response, duration = server.query(sql)
                    check(response)
                    timings.append(duration)
                results[name] = {"first_ms": first, "timings_ms": timings}
                print(label, name, {"first_ms": first, **b.percentiles(timings)}, flush=True)
            timings = []
            for _, sql, check in moving:
                response, duration = server.query(sql)
                check(response)
                timings.append(duration)
            results["moving_2000"] = {"first_ms": timings[0], "timings_ms": timings}
            print(label, "moving_2000", b.percentiles(timings), flush=True)
        finally:
            server.stop()
        if hashes(data) != source_hash:
            raise RuntimeError("source segment bytes changed")
        # No writes or compaction should alter a stabilized query fixture.
        if hashes(root / "data") != source_hash:
            raise RuntimeError("query fixture segment layout changed during measurement")
        return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for field in ("mini", "ctl", "influx", "dotnet", "mini-fixture", "influx-fixture", "work-root", "output"):
        ap.add_argument("--"+field, type=pathlib.Path, required=True)
    ap.add_argument("--points", type=int, nargs="+", default=[2048,1024])
    ap.add_argument("--samples", type=int, default=6500)
    ap.add_argument("--warmups", type=int, default=3)
    ap.add_argument("--iterations", type=int, default=7)
    a = ap.parse_args()
    if any(not 256 <= p <= 8192 for p in a.points) or len(set(a.points)) != len(a.points):
        ap.error("unique block point limits in 256..8192 are required")
    if a.samples < 100 or a.warmups < 1 or a.iterations < 1: ap.error("invalid sizes")
    for field in ("mini", "ctl", "influx", "dotnet", "mini_fixture", "influx_fixture", "work_root"):
        setattr(a, field, getattr(a,field).resolve(strict=True))
    for fixture in (a.mini_fixture, a.influx_fixture):
        if not fixture.name.startswith("industrial-bench-") or not (fixture / "server.log").is_file():
            ap.error("use isolated industrial-storage-bench.py --keep fixtures")
    data = a.mini_fixture / "data"
    original = hashes(data)
    cases = sorted(q.scenarios(a.samples), key=lambda c: (c[0] != "time_all_2000", c[0]))
    # Shift by different amounts, including a potential block boundary. No identical
    # time predicate is repeated in the moving-window trace.
    moving = [
        next(c for c in q.scenarios(a.samples, shift) if c[0] == "time_all_2000")
        for shift in (3,8,15,25,60,120,240,480)
        if a.samples // 2 + shift + 20 < a.samples
    ]
    if not moving: ap.error("samples too small for moving trace")
    with tempfile.TemporaryDirectory(prefix="layout-repack-", dir=a.work_root) as work:
        layouts = {"original": data}
        storage = {"original": b.footprint(data)}
        for points in a.points:
            target = pathlib.Path(work) / str(points)
            result = subprocess.run([str(a.dotnet), str(a.ctl), "repack", "--data", str(data),
                "--output", str(target), "--query-block-points", str(points), "--format", "json"],
                check=True, capture_output=True, text=True)
            print("repack", points, result.stdout.strip(), flush=True)
            layouts[str(points)] = target
            storage[str(points)] = b.footprint(target)
        if hashes(data) != original: raise RuntimeError("repack modified source segments")
        measured = defaultdict(lambda: defaultdict(lambda: {"first_ms": [], "timings_ms": []}))
        for label in [*layouts, *reversed(layouts), "influx"]:
            engine = "influx" if label == "influx" else "mini"
            binary = a.influx if label == "influx" else a.mini
            fixture = a.influx_fixture / "data" if label == "influx" else layouts[label]
            for name, result in run(a, engine, binary, fixture, cases, moving, label).items():
                measured[label][name]["first_ms"].append(result["first_ms"])
                measured[label][name]["timings_ms"].extend(result["timings_ms"])
        storage["influx"] = b.footprint(a.influx_fixture / "data")
        result = {"storage": storage, "queries": {
            label: {name: {"first_ms": v["first_ms"], "iterations": len(v["timings_ms"]), **b.percentiles(v["timings_ms"])}
                    for name,v in queries.items()}
            for label,queries in measured.items()
        }}
        if hashes(data) != original: raise RuntimeError("source segment bytes changed")
        a.output.write_text(json.dumps(result, indent=2)+"\n")
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
