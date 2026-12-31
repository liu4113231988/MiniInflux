#!/usr/bin/env python3
"""Compare first-query and concurrent query latency on identical stopped fixtures.

No OS page-cache drop or production data. Each cold case starts a fresh process,
with the MiniInflux baseline and candidate using copies of the exact same .seg
files. Every query verifies raw rows or count/sum/mean/min/max against the
deterministic industrial fixture. HTTP latency excludes verification and copy.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import importlib.util
import json
import os
import pathlib
import shutil
import tempfile
import time
import urllib.parse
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


def independent_query(port, sql):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=180)
    begin = time.perf_counter()
    try:
        conn.request("POST", "/query?" + urllib.parse.urlencode({"db":b.DB,"epoch":"ns","q":sql}))
        resp = conn.getresponse()
        body = resp.read()
        elapsed = (time.perf_counter() - begin) * 1000
        if resp.status != 200:
            raise RuntimeError(f"query HTTP {resp.status}: {body[:200]}")
        data = json.loads(body)
        if "error" in data or any("error" in r for r in data.get("results", [])):
            raise RuntimeError(str(data))
        return data["results"][0].get("series", []), elapsed
    finally:
        conn.close()


def run(args, label, binary, source, workers, cases, concurrent, parallel=False):
    engine = "influx" if label == "influx" else "mini"
    before = hashes(source)
    with tempfile.TemporaryDirectory(prefix="cold-query-", dir=args.work_root) as temp:
        root = pathlib.Path(temp)
        shutil.copytree(source, root / "data")
        server = b.Server(SimpleNamespace(engine=engine,binary=binary,dotnet=args.dotnet,durability="sync"), root)
        # No inherited settings can cause the baseline or serial candidate to
        # accidentally use a different layout between processes.
        previous = os.environ.get("Storage__ReadDecodeParallelism")
        os.environ["Storage__ReadDecodeParallelism"] = str(workers)
        try:
            try:
                startup = server.start()
            finally:
                if previous is None: os.environ.pop("Storage__ReadDecodeParallelism",None)
                else: os.environ["Storage__ReadDecodeParallelism"] = previous
            results = {"startup_ms":[startup]}
            if parallel:
                begin = time.perf_counter()
                with ThreadPoolExecutor(max_workers=len(concurrent)) as executor:
                    futures = [executor.submit(independent_query, server.port, sql) for _,sql,_ in concurrent]
                    responses = [future.result() for future in futures]
                wall = (time.perf_counter()-begin)*1000
                for (_,_,verify),(data,_) in zip(concurrent,responses): verify(data)
                results["cold_concurrent_ms"]=[ms for _,ms in responses]
                results["cold_concurrent_wall_ms"]=[wall]
            else:
                for i,(name,sql,verify) in enumerate(cases):
                    response, first_ms = server.query(sql)
                    verify(response)
                    if i == 0: results["cold_first_ms"]=[first_ms]
                    for _ in range(args.warmups):
                        response,_ = server.query(sql); verify(response)
                    times=[]
                    for _ in range(args.iterations):
                        response,elapsed = server.query(sql); verify(response); times.append(elapsed)
                    results[name]=times
        finally:
            server.stop()
        if hashes(source)!=before or hashes(root/"data")!=before:
            raise RuntimeError("segment bytes changed during read-only benchmark")
    print(label, "concurrent" if parallel else "single",
          {name:b.percentiles(times) for name,times in results.items()},flush=True)
    return results


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for field in ("baseline","candidate","influx","dotnet","mini-fixture","influx-fixture","work-root","output"):
        ap.add_argument("--"+field,type=pathlib.Path,required=True)
    ap.add_argument("--samples",type=int,default=6500)
    ap.add_argument("--workers",type=int,default=4,choices=range(1,9))
    ap.add_argument("--warmups",type=int,default=3)
    ap.add_argument("--iterations",type=int,default=9)
    ap.add_argument("--rounds",type=int,default=2)
    ap.add_argument("--skip-concurrent",action="store_true")
    a=ap.parse_args()
    for field in ("baseline","candidate","influx","dotnet","mini_fixture","influx_fixture","work_root"):
        setattr(a,field,getattr(a,field).resolve(strict=True))
    if a.samples<100 or a.warmups<1 or a.iterations<1 or a.rounds<1: ap.error("invalid sizes")
    for fixture in (a.mini_fixture,a.influx_fixture):
        if not fixture.name.startswith("industrial-bench-") or not (fixture/"server.log").is_file():
            ap.error("use industrial-storage-bench.py --keep fixtures")
    cases=sorted(q.scenarios(a.samples),key=lambda case:(case[0]!="time_all_2000",case[0]))
    concurrent=[
        next(c for c in q.scenarios(a.samples,shift) if c[0]=="time_all_2000")
        for shift in (0,8,60,120) if a.samples//2+shift+20<a.samples
    ]
    configs={"baseline":(a.baseline,a.mini_fixture/"data",1),
             "candidate_serial":(a.candidate,a.mini_fixture/"data",1),
             "candidate_parallel":(a.candidate,a.mini_fixture/"data",a.workers),
             "influx":(a.influx,a.influx_fixture/"data",1)}
    stats=defaultdict(lambda:defaultdict(list))
    order=["baseline","candidate_serial","candidate_parallel"]
    for n in range(a.rounds):
        for label in (order if n%2==0 else reversed(order)):
            binary,source,workers=configs[label]
            for name,values in run(a,label,binary,source,workers,cases,concurrent).items():
                stats[label][name].extend(values)
            if not a.skip_concurrent:
                for name,values in run(a,label,binary,source,workers,cases,concurrent,parallel=True).items():
                    stats[label][name].extend(values)
    for _ in range(a.rounds):
        binary,source,workers=configs["influx"]
        for name,values in run(a,"influx",binary,source,workers,cases,concurrent).items():
            stats["influx"][name].extend(values)
        if not a.skip_concurrent:
            for name,values in run(a,"influx",binary,source,workers,cases,concurrent,parallel=True).items():
                stats["influx"][name].extend(values)
    result={label:{name:{"samples":len(values),"raw_ms":values,**b.percentiles(values)} for name,values in metrics.items()}
            for label,metrics in stats.items()}
    a.output.write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    main()
