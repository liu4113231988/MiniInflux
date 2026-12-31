#!/usr/bin/env python3
"""Measure real JIT/native cold-query latency and EXPLAIN ANALYZE phase timings.

Uses stopped fixtures from industrial-storage-bench.py --keep. A cold case is
the first query after /ping in a new process, not an OS page-cache drop.
Profile runs use separate processes; no timing instrumentation is enabled for
the ordinary latency measurements. Source data is never opened by a server.
"""
import argparse
import importlib.util
import json
import os
import pathlib
import shutil
import tempfile
from collections import defaultdict
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("cold", pathlib.Path(__file__).with_name("industrial-cold-bench.py"))
cold = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cold)
b, q = cold.b, cold.q


def profile(args, fixture, binary, sql, verify, workers):
    source = fixture / "data"
    before = cold.hashes(source)
    with tempfile.TemporaryDirectory(prefix="phase-query-", dir=args.work_root) as tmp:
        root = pathlib.Path(tmp)
        shutil.copytree(source, root / "data")
        server = b.Server(SimpleNamespace(engine="mini", binary=binary, dotnet=args.dotnet, durability="sync"), root)
        old = os.environ.get("Storage__ReadDecodeParallelism")
        os.environ["Storage__ReadDecodeParallelism"] = str(workers)
        try:
            server.start()
            phases = {}
            for label in ("first", "warm"):
                result, elapsed = server.query("EXPLAIN ANALYZE " + sql)
                values = dict(result[0]["values"])
                if "error" in values or values.get("used_projected_column_scan") is not True:
                    raise RuntimeError(f"unexpected projection plan: {values}")
                if values.get("column_decode_calls", 0) <= 0 or values.get("projected_aggregate_calls") != 1:
                    raise RuntimeError(f"missing phase measurements: {values}")
                values["http_ms"] = elapsed
                phases[label] = values
                data, _ = server.query(sql)
                verify(data)
        finally:
            if old is None:
                os.environ.pop("Storage__ReadDecodeParallelism", None)
            else:
                os.environ["Storage__ReadDecodeParallelism"] = old
            server.stop()
        if cold.hashes(source) != before or cold.hashes(root / "data") != before:
            raise RuntimeError("segment bytes changed")
    return phases


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for field in ("jit", "native-baseline", "native-candidate", "dotnet", "mini-fixture", "work-root", "output"):
        ap.add_argument("--" + field, type=pathlib.Path, required=True)
    ap.add_argument("--profile-baseline", type=pathlib.Path, help="optional pre-optimization binary with EXPLAIN phase diagnostics")
    ap.add_argument("--influx", type=pathlib.Path)
    ap.add_argument("--influx-fixture", type=pathlib.Path)
    ap.add_argument("--native-cold-only", action="store_true", help="repeat just the first broad query on both native builds; omit phase profiling")
    ap.add_argument("--samples", type=int, default=6500)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--workers", type=int, default=1, choices=range(1, 9))
    ap.add_argument("--warmups", type=int, default=2)
    ap.add_argument("--iterations", type=int, default=5)
    args = ap.parse_args()
    if bool(args.influx) != bool(args.influx_fixture):
        ap.error("--influx and --influx-fixture are required together")
    if args.rounds < 1 or args.iterations < 1 or args.warmups < 1 or args.samples < 100:
        ap.error("invalid benchmark bounds")
    for field in ("jit", "native_baseline", "native_candidate", "dotnet", "mini_fixture", "work_root",
                  "influx", "influx_fixture", "profile_baseline"):
        value = getattr(args, field)
        if value is not None:
            setattr(args, field, value.resolve(strict=True))
    if args.jit.suffix != ".dll":
        ap.error("--jit must point to the managed MiniInflux.dll")
    for binary in (args.native_baseline, args.native_candidate, args.profile_baseline):
        if binary is not None and (binary.suffix == ".dll" or not os.access(binary, os.X_OK)
                                   or binary.with_suffix(".runtimeconfig.json").exists()):
            ap.error("use the published Native AOT executable, not a managed DLL/apphost")
    for fixture in (args.mini_fixture, args.influx_fixture):
        if fixture is not None and (not fixture.name.startswith("industrial-bench-") or not (fixture / "server.log").is_file()):
            ap.error("use stopped industrial-storage-bench.py --keep fixtures")
    cases = sorted(q.scenarios(args.samples), key=lambda case: (case[0] != "time_all_2000", case[0]))
    _, sql, verify = cases[0]
    configs = {
        "jit": (args.jit, args.mini_fixture, args.workers),
        "native_baseline": (args.native_baseline, args.mini_fixture, args.workers),
        "native_candidate": (args.native_candidate, args.mini_fixture, args.workers)
    }
    if args.influx is not None:
        configs["influx"] = (args.influx, args.influx_fixture, 1)
    if args.native_cold_only:
        cases = cases[:1]
        configs = {name: config for name, config in configs.items() if name.startswith("native_")}
    stats = defaultdict(lambda: defaultdict(list))
    profiles = defaultdict(list)
    for i in range(args.rounds):
        order = list(configs)
        if i % 2: order.reverse()
        for label in order:
            binary, fixture, workers = configs[label]
            metrics = cold.run(args, label, binary, fixture / "data", workers, cases, [])
            for name, values in metrics.items():
                stats[label][name].extend(values)
        if args.native_cold_only: continue
        profile_configs = [("candidate", args.native_candidate)]
        if args.profile_baseline is not None:
            profile_configs.insert(0, ("baseline", args.profile_baseline))
        if i % 2: profile_configs.reverse()
        for label, binary in profile_configs:
            measured = profile(args, args.mini_fixture, binary, sql, verify, args.workers)
            print("profile", label, json.dumps(measured), flush=True)
            profiles[label].append(measured)
    result = {
        "latency": {label: {name: {"samples": len(values), "raw_ms": values, **b.percentiles(values)}
                            for name, values in metrics.items()} for label, metrics in stats.items()},
        "profiles": profiles
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
