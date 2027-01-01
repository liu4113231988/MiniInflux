#!/usr/bin/env python3
"""Verify bounded exact COUNT on a large history with late duplicate writes.

Run against stopped industrial-storage-bench fixtures only. Copy before writing.
Measure process RSS during COUNT, verify the exact distinct count and updated
raw value, then restart and verify again. Optional capped metadata admission
tests the incomplete-index fallback without changing the physical layout.
"""
import argparse
import importlib.util
import json
import os
import pathlib
import shutil
import tempfile
import threading
from types import SimpleNamespace

spec=importlib.util.spec_from_file_location("cold",pathlib.Path(__file__).with_name("industrial-cold-bench.py"))
cold=importlib.util.module_from_spec(spec)
spec.loader.exec_module(cold)
b=cold.b


def rss(pid):
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"): return int(line.split()[1])*1024
    raise RuntimeError("VmRSS missing")


def run(args,label,binary):
    source=args.fixture/"data"
    before=cold.hashes(source)
    with tempfile.TemporaryDirectory(prefix="overlap-count-",dir=args.work_root) as tmp:
        root=pathlib.Path(tmp)
        shutil.copytree(source,root/"data")
        server=b.Server(SimpleNamespace(engine="mini",binary=binary,dotnet=None,durability="sync"),root)
        expected=args.samples*b.SERIES-sum((args.samples+36-((-sid)%37))//37
                                           for sid in range(b.SERIES) if sid%6==5)
        tick=args.samples//2
        payload=bytearray()
        duplicates=0
        for sid in range(b.SERIES):
            p=b.sample(sid,tick)
            if p:
                ts,v=p; updated=format(float(v)+.125,".16g")
                payload+=b.PREFIXES[sid]+updated.encode()+b" "+str(ts).encode()+b"\n"
                duplicates+=1
        expected_value=float(b.sample(0,tick)[1])+.125
        ts=b.sample(0,tick)[0]
        peak=[]
        stop=threading.Event()
        def sampler():
            while not stop.is_set():
                try: peak.append(rss(server.proc.pid))
                except (FileNotFoundError,ProcessLookupError): return
                stop.wait(.1)
        def count():
            data,ms=server.query("SELECT count(value) AS c FROM telemetry")
            if b.rows(data)[0]["c"]!=expected:
                raise RuntimeError(f"duplicate inflated/omitted count {data}, expected {expected}")
            return ms
        def raw():
            data,_=server.query(f"SELECT value FROM telemetry WHERE sensor='s0000' AND time = {ts}")
            rows=b.rows(data)
            if len(rows)!=1 or rows[0]["value"]!=expected_value:
                raise RuntimeError(f"last write wins mismatch: {rows}")
        def metadata_stats():
            status,body,_,_=server.request("GET","/debug/stats")
            if status!=200: raise RuntimeError(f"debug/stats HTTP {status}")
            values=json.loads(body)
            wanted={"segmentmetadatacacheestimatedbytes","segmentmetadatacachelimitbytes","segmentmetadataincompleterps",
                    "lastqueryestimatedpeakbytes","memorybufferpoints","queryerrortotal"}
            return {k:v for k,v in values.items() if k.lower() in wanted}
        try:
            startup=server.start()
            initial=metadata_stats()
            status,body,_,_=server.request("POST","/write?db=industrial&precision=ns",payload)
            if status!=204: raise RuntimeError(f"duplicate write HTTP {status}: {body[:200]}")
            t=threading.Thread(target=sampler,daemon=True)
            t.start()
            try: overlap_count_ms=count()
            finally:
                stop.set()
                t.join()
            after_count=metadata_stats()
            raw()
            status,body,_,_=server.request("GET","/health")
            if status!=200: raise RuntimeError(f"health HTTP {status}")
            health=json.loads(body)
            server.stop()
            restart=server.start()
            restart_count_ms=count()
            raw()
            after_restart=metadata_stats()
        finally:
            server.stop()
        if cold.hashes(source)!=before: raise RuntimeError("source fixture changed")
    result={"label":label,"series":args.series,"history_points":expected,"duplicate_writes":duplicates,
            "query_memory_limit_mib":args.memory_mib,"metadata_limit_mib":args.metadata_budget_mib,
            "startup_ms":startup,"overlap_count_ms":overlap_count_ms,"peak_rss_bytes":max(peak),
            "initial_stats":initial,"after_count":after_count,"restart_ms":restart,
            "restart_count_ms":restart_count_ms,"after_restart":after_restart,"health":health}
    print(json.dumps(result),flush=True)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ("baseline","candidate","fixture","work-root","output"):
        p.add_argument("--"+n,type=pathlib.Path,required=n!="candidate")
    p.add_argument("--series",type=int,default=5000)
    p.add_argument("--samples",type=int,default=10400)
    p.add_argument("--memory-mib",type=int,default=128)
    p.add_argument("--metadata-budget-mib",type=int,default=256)
    a=p.parse_args()
    if not 2000<=a.series<=10000 or not 100<=a.samples<=20000 or a.series*a.samples>60_000_000 or not 16<=a.memory_mib<=512 or not 0<=a.metadata_budget_mib<=512:
        p.error("invalid bounds")
    for n in ("baseline","candidate","fixture","work_root"):
        v=getattr(a,n)
        if v is not None: setattr(a,n,v.resolve(strict=True))
    if not a.fixture.name.startswith("industrial-bench-") or not (a.fixture/"server.log").is_file():
        p.error("use stopped generated fixture")
    for binary in (a.baseline,a.candidate):
        if binary and (binary.suffix==".dll" or binary.with_suffix(".runtimeconfig.json").exists() or not os.access(binary,os.X_OK)):
            p.error("use Native AOT executables")
    b.configure_series(a.series)
    os.environ["Storage__MaxQueryMemoryBytes"]=str(a.memory_mib*(1<<20))
    os.environ["Storage__MaxSegmentMetadataCacheBytes"]=str(a.metadata_budget_mib*(1<<20))
    results=[]
    for label,binary in (("baseline",a.baseline),("candidate",a.candidate)):
        if binary:
            results.append(run(a,label,binary))
            a.output.write_text(json.dumps(results,indent=2)+"\n")

if __name__=="__main__":
    main()
