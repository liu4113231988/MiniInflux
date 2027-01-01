#!/usr/bin/env python3
"""Isolated sustained mixed workload against stopped industrial fixtures.

Closed-loop readers (no claim about open-loop latency), paced synchronous WAL
writes to the SAME measurement/series, fixed historical and recent acknowledged
windows, exact count/min/max/raw and tolerance-checked sums. Linux /proc RSS,
CPU, physical data footprint and per-phase latency. Each run uses a fresh copy.
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import math
import os
import pathlib
import random
import shutil
import tempfile
import threading
import time
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("cold", pathlib.Path(__file__).with_name("industrial-cold-bench.py"))
cold = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cold)
b = cold.b


def aggregation(sensors, start, stop):
    step = 5 * b.INTERVAL
    values = defaultdict(list)
    for tick in range(max(0, (start-b.ORIGIN)//b.INTERVAL-1), (stop-b.ORIGIN)//b.INTERVAL+2):
        for sid in sensors:
            p = b.sample(sid, tick)
            if p and start <= p[0] < stop:
                values[p[0]//step*step].append(float(p[1]))
    return {k: (len(v), math.fsum(v), min(v), max(v)) for k,v in values.items()}


def aggregate_case(start, stop, sensors, condition, expected=None):
    if expected is None:
        expected = aggregation(sensors, start, stop)
    sql = (f"SELECT count(value) AS c,sum(value) AS s,min(value) AS n,max(value) AS x,mean(value) AS a "
           f"FROM telemetry WHERE time >= {start} AND time < {stop}{condition} GROUP BY time(5m) fill(none)")
    def check(series):
        rows = b.rows(series)
        actual = {r["time"]: r for r in rows}
        if actual.keys() != expected.keys() or len(actual) != len(rows):
            raise RuntimeError(f"bucket mismatch {sql}: {actual.keys()} vs {expected.keys()}")
        for k, (count, total, lo, hi) in expected.items():
            r = actual[k]
            if (r["c"] != count or r["n"] != lo or r["x"] != hi
                    or not math.isclose(r["s"], total, rel_tol=1e-11, abs_tol=1e-10)
                    or not math.isclose(r["a"], total/count, rel_tol=1e-11, abs_tol=1e-10)):
                raise RuntimeError(f"aggregate mismatch {sql}: {r} vs {expected[k]}")
    return sql, check


def historical_cases(samples):
    cases = defaultdict(list)
    for index in range(8):
        mid = samples * (index+1)//9
        start = b.ORIGIN + (mid-10)*b.INTERVAL
        stop = start + 20*b.INTERVAL
        cases["historical_broad"].append(aggregate_case(start, stop, range(b.SERIES), ""))
        station = index*2 if b.SERIES == 2000 else index * (b.SERIES//100-1)//7
        cases["historical_station"].append(aggregate_case(start,stop,range(station*100,(station+1)*100),f" AND station='u{station:02d}'"))
        sid = index*200 if b.SERIES == 2000 else index*(b.SERIES-1)//7
        expected = [(ts,v) for ts,v in b.expected_series(sid, samples, max(0,mid-11),mid+11) if start <= ts < stop]
        sql = f"SELECT value FROM telemetry WHERE sensor='s{sid:04d}' AND time >= {start} AND time < {stop} ORDER BY time ASC"
        def check(series, expected=expected):
            if [(r["time"],float(r["value"])) for r in b.rows(series)] != expected:
                raise RuntimeError("historical raw values mismatch")
        cases["historical_raw"].append((sql,check))
    return cases


def proc_sample(pid, root):
    status = pathlib.Path(f"/proc/{pid}/status").read_text()
    fields = dict(line.split(":",1) for line in status.splitlines() if ":" in line)
    # comm may contain spaces or parentheses; fields after the last ')' start at state.
    stat = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()
    try:
        disk = b.footprint(root / "data")
    except FileNotFoundError:
        # A sampled file may be retired by compaction between enumeration and stat.
        # Missing sample is not a zero-byte reading.
        disk = None
    return {"rss_bytes": int(fields["VmRSS"].split()[0])*1024,
            "threads": int(fields["Threads"]),
            "cpu_seconds": (int(stat[11])+int(stat[12]))/os.sysconf("SC_CLK_TCK"),
            "disk_bytes": disk["allocated_bytes"] if disk else None,
            "wal_bytes": disk["categories"].get("wal",{}).get("allocated_bytes",0) if disk else None,
            "segments": sum(disk["categories"].get(k,{}).get("files",0) for k in ("segment","tsm")) if disk else None}


def summarize(values):
    return {"requests":len(values), **b.percentiles(values)} if values else {"requests":0}


def run(args, label, binary, engine, fixture, cases, readers, seconds):
    before = cold.hashes(fixture / "data")
    with tempfile.TemporaryDirectory(prefix="mixed-bench-",dir=args.work_root) as tmp:
        root = pathlib.Path(tmp)
        shutil.copytree(fixture/"data",root/"data")
        server = b.Server(SimpleNamespace(engine=engine,binary=binary,dotnet=args.dotnet,durability="sync"),root)
        stop = threading.Event()
        lock = threading.Lock()
        ack = []
        writes = []
        write_points = 0
        preload_points = 0
        samples = []
        errors = []
        stopped_early = None
        started = None
        def client():
            c = b.Server(server.args,root)
            c.port = server.port
            return c
        def write_tick(c, tick):
            payload=bytearray()
            buckets=defaultdict(list)
            for sid in range(b.SERIES):
                p=b.sample(sid,tick)
                if p:
                    ts,v=p
                    payload += b.PREFIXES[sid]+v.encode()+b" "+str(ts).encode()+b"\n"
                    buckets[ts//(5*b.INTERVAL)*(5*b.INTERVAL)].append(float(v))
            summary={k:(len(v),math.fsum(v),min(v),max(v)) for k,v in buckets.items()}
            status,body,_,ms=c.request("POST","/write?db=industrial&precision=ns",payload,timeout=120)
            if status!=204:
                raise RuntimeError(f"write HTTP {status}: {body[:200]}")
            return summary, ms, sum(x[0] for x in summary.values())

        def writer():
            nonlocal write_points
            c=client()
            try:
                # Fixed planned rate; if behind schedule do not create unbounded queued writes.
                tick = args.samples + args.preload_sweeps
                deadline=time.monotonic()
                while not stop.is_set():
                    summary,ms,points=write_tick(c,tick)
                    with lock:
                        ack.append((tick,summary))
                        writes.append(ms)
                        write_points+=points
                    tick+=1
                    deadline=max(deadline+args.write_interval,time.monotonic())
                    stop.wait(max(0,deadline-time.monotonic()))
            except Exception as ex:
                with lock: errors.append(f"writer: {ex}")
                stop.set()
            finally: c.close_http()
        def reader(index):
            rng=random.Random(7319+index)
            c=client()
            timings=defaultdict(list)
            try:
                while not stop.is_set():
                    category=rng.choices(["historical_broad","historical_station","historical_raw","recent_broad"],[4,2,2,2])[0]
                    if category=="recent_broad":
                        with lock: subset=ack[-5:]
                        if len(subset)<5:
                            category="historical_broad"
                        else:
                            start=b.ORIGIN+subset[0][0]*b.INTERVAL-51_000_000
                            end=b.ORIGIN+subset[-1][0]*b.INTERVAL+51_000_000
                            # Exactly the acknowledged sweeps, including jitter. No future sweep
                            # can overlap, so concurrent writes cannot change the expected result.
                            merged=defaultdict(list)
                            for _,summary in subset:
                                for k,v in summary.items(): merged[k].append(v)
                            expected={k:(sum(v[0] for v in vs),math.fsum(v[1] for v in vs),min(v[2] for v in vs),max(v[3] for v in vs)) for k,vs in merged.items()}
                            sql,check=aggregate_case(start,end,range(b.SERIES),"",expected)
                    if category!="recent_broad":
                        sql,check=rng.choice(cases[category])
                    data,ms=c.query(sql)
                    check(data)
                    timings[category].append(ms)
            except Exception as ex:
                with lock: errors.append(f"reader {index}: {ex}")
                stop.set()
            finally: c.close_http()
            return timings
        try:
            startup=server.start()
            for tick in range(args.samples,args.samples+args.preload_sweeps):
                summary,_,points=write_tick(server,tick)
                ack.append((tick,summary))
                preload_points+=points
            started=time.monotonic()
            with ThreadPoolExecutor(max_workers=readers+1) as pool:
                writer_future=pool.submit(writer)
                futures=[pool.submit(reader,i) for i in range(readers)]
                try:
                    while not stop.is_set() and time.monotonic()-started<seconds:
                        sample = {"elapsed_s":time.monotonic()-started,**proc_sample(server.proc.pid,root)}
                        if engine == "mini":
                            status, body, _, _ = server.request("GET","/debug/stats",timeout=10)
                            if status == 200:
                                stats = json.loads(body)
                                wanted = ("memorybufferpoints","flushsnapshotpoints","compactionbacklogtasks",
                                          "compactiontaskstotal","compactionrunning","queryerrortotal","querytimeouttotal")
                                sample["engine_stats"] = {k:v for k,v in stats.items() if k.lower() in wanted}
                                status, body, _, _ = server.request("GET","/health",timeout=10)
                                if status != 200:
                                    raise RuntimeError(f"health HTTP {status}: {body[:200]}")
                                sample["health"] = json.loads(body)
                            else:
                                raise RuntimeError(f"debug/stats HTTP {status}")
                        samples.append(sample)
                        if args.rss_soft_limit_mib and sample["rss_bytes"] >= args.rss_soft_limit_mib * (1 << 20):
                            stopped_early = f"RSS soft limit {args.rss_soft_limit_mib} MiB"
                            break
                        stop.wait(min(2,max(0,seconds-(time.monotonic()-started))))
                finally: stop.set()
                writer_future.result()
                timings=defaultdict(list)
                for f in futures:
                    for category,values in f.result().items(): timings[category].extend(values)
            elapsed=time.monotonic()-started
            if errors: raise RuntimeError("; ".join(errors))
            if len(writes)<5 or not timings["recent_broad"]:
                raise RuntimeError("insufficient concurrent writes/recent queries")
            jitter=[s for s in range(b.SERIES) if s%6==5]
            expected_count=args.samples*b.SERIES-sum((args.samples+36-((-s)%37))//37 for s in jitter)+preload_points+write_points
            count_sql="SELECT count(value) AS c FROM telemetry"
            def verify_count():
                data,ms=server.query(count_sql)
                if b.rows(data)[0]["c"]!=expected_count:
                    raise RuntimeError(f"final count mismatch: {data} expected {expected_count}")
                return ms
            if args.flush_before_final_check and engine == "mini":
                # Outside the timed mixed workload; recent queries already checked
                # acknowledged values in the live buffer. Avoid a huge unflushed
                # full-series count dominating the verification wall time.
                server.admin("flush")
            final_count_ms = verify_count()
            if engine == "mini":
                status, body, _, _ = server.request("GET","/health",timeout=10)
                if status != 200:
                    raise RuntimeError(f"final health HTTP {status}: {body[:200]}")
                final_health = json.loads(body)
            else:
                final_health = None
            server.stop()
            restart=server.start()
            restarted_count_ms = verify_count()
            # Verify oldest/history and latest written raw series after clean restart.
            for sql,check in [cases["historical_raw"][0],cases["historical_broad"][0]]:
                data,_=server.query(sql);check(data)
            last=ack[-1][0]
            raw=f"SELECT value FROM telemetry WHERE sensor='s0000' AND time >= {b.ORIGIN+args.samples*b.INTERVAL} ORDER BY time ASC"
            data,_=server.query(raw)
            if [(r["time"],float(r["value"])) for r in b.rows(data)] != b.expected_series(0,last+1,args.samples):
                raise RuntimeError("restarted write series mismatch")
        finally:
            server.stop()
            if cold.hashes(fixture/"data")!=before:
                raise RuntimeError("source fixture segments changed")
        result={"engine":engine,"label":label,"readers":readers,"series":b.SERIES,"nominal_samples":args.samples,"target_seconds":seconds,"elapsed_s":elapsed,"stopped_early":stopped_early,
                "startup_ms":startup,"restart_ms":restart,"preload_points":preload_points,"write_points":write_points,
                "write_points_per_s":write_points/elapsed,"write_ms":summarize(writes),
                "read_qps":sum(map(len,timings.values()))/elapsed,
                "query_ms":{k:summarize(v) for k,v in timings.items()},
                "peak_rss_bytes":max(s["rss_bytes"] for s in samples),"peak_wal_bytes":max((s["wal_bytes"] for s in samples if s["wal_bytes"] is not None), default=None),
                "peak_segments":max((s["segments"] for s in samples if s["segments"] is not None), default=None),
                "storage_failures": max([next((v for k,v in s.get("health",{}).items() if k.lower()=="storagefailures"),0) for s in samples] +
                                        [next((v for k,v in (final_health or {}).items() if k.lower()=="storagefailures"),0)]),
                "final_count_ms":final_count_ms,"restarted_count_ms":restarted_count_ms,
                "samples":samples,"final_health":final_health,
                "final_verified_points":expected_count,"stopped_footprint":b.footprint(root/"data")}
        print(json.dumps({k:v for k,v in result.items() if k!="samples"}),flush=True)
        return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("baseline","candidate","influx","mini-fixture","influx-fixture","work-root","output","dotnet"):
        p.add_argument("--"+name,type=pathlib.Path,required=name in ("baseline","mini-fixture","work-root","output"))
    p.add_argument("--samples",type=int,default=6500)
    p.add_argument("--series",type=int,default=2000)
    p.add_argument("--readers",type=int,nargs="+",default=[4,8,16])
    p.add_argument("--seconds",type=int,default=120)
    p.add_argument("--rounds",type=int,default=1)
    p.add_argument("--write-interval",type=float,default=.2)
    p.add_argument("--preload-sweeps", type=int, default=0, help="optional unmeasured writes before mixed load; use with a larger test-only flush threshold")
    p.add_argument("--flush-before-final-check",action="store_true",help="flush Mini after timed workload but before the full count verification (recent queries still check live data)")
    p.add_argument("--rss-soft-limit-mib",type=int,default=0,help="stop issuing load after sampled RSS exceeds this limit; report early termination (not a hard OOM guard)")
    a=p.parse_args()
    if not 100<=a.samples<=20000 or not 2000<=a.series<=10000 or a.samples*a.series>60_000_000 or not 10<=a.seconds<=3600 or not 1<=a.rounds<=10 or not all(1<=r<=32 for r in a.readers) or not .05<=a.write_interval<=5 or not 0<=a.preload_sweeps<=400 or a.rss_soft_limit_mib < 0:
        p.error("invalid workload bounds")
    if bool(a.influx)!=bool(a.influx_fixture): p.error("provide both influx binary and fixture")
    for field in ("baseline","candidate","influx","mini_fixture","influx_fixture","work_root","dotnet"):
        v=getattr(a,field)
        if v is not None: setattr(a,field,v.resolve(strict=True))
    for f in (a.mini_fixture,a.influx_fixture):
        if f is not None and (not f.name.startswith("industrial-bench-") or not (f/"server.log").is_file()):
            p.error("use stopped generated industrial-storage-bench --keep fixtures")
    for binary in (a.baseline,a.candidate):
        if binary and (binary.suffix==".dll" or binary.with_suffix(".runtimeconfig.json").exists() or not os.access(binary,os.X_OK)):
            p.error("use Native AOT executable")
    configs=[("baseline",a.baseline,"mini",a.mini_fixture)]
    if a.candidate: configs.append(("candidate",a.candidate,"mini",a.mini_fixture))
    if a.influx: configs.append(("influx",a.influx,"influx",a.influx_fixture))
    b.configure_series(a.series)
    cases=historical_cases(a.samples)
    results=[]
    for readers in a.readers:
        for round_number in range(a.rounds):
            order=configs if round_number%2==0 else configs[::-1]
            for label,binary,engine,fixture in order:
                results.append(run(a,label,binary,engine,fixture,cases,readers,a.seconds))
                a.output.write_text(json.dumps(results,indent=2)+"\n")

if __name__=="__main__":
    main()
