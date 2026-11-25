#!/usr/bin/env python3
"""Verify DISCO release timing on the five nodes used for the smoke test."""
import argparse
import csv
import json
import math
import selectors
import shlex
import statistics
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from run import BASE, ROUTER, SINKS, preflight, remote, smoke, ssh


@contextmanager
def service(role, command, logfile):
    with logfile.open("w") as err, subprocess.Popen(ssh(role, command), stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=err, text=True) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                if not selector.select(30):
                    raise RuntimeError(f"{role} startup timed out. See {logfile}")
            first = proc.stdout.readline().strip()
            if not first:
                raise RuntimeError(f"{role} startup failed. See {logfile}")
            yield first
        finally:
            try:
                proc.communicate(timeout=35)  # closes stdin, ending the remote service
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate()
                raise RuntimeError(f"{role} service shutdown timed out. See {logfile}")
            if proc.returncode:
                raise RuntimeError(f"{role} service failed. See {logfile}")


def stats(values):
    values = sorted(values)
    return dict(p50=statistics.median(values), p95=values[math.ceil(0.95 * len(values)) - 1],
                maximum=values[-1])


def clock_interval(samples):
    # Source time minus sink time lies in [t3-t4, t2-t1] for this exchange.
    if not samples:
        return None
    a, b, c, d = min(samples, key=lambda v: (v[3]-v[0]) - (v[2]-v[1]))
    return (a + (d-a)//2, c-d, b-a)


def analyze(folder):
    def rows(filename):
        with (folder / filename).open(newline="") as f:
            return list(csv.DictReader(f))
    source = rows("source.csv")
    coflows = {r["coflow_id"] for r in source}
    if len(coflows) != 1 or len(source) != 720:
        raise ValueError("Expected 720 source rows for one coflow")
    coflow = coflows.pop()
    expected = {(str(m), str(p)) for m in range(1, 81) for p in range(3)}
    arrivals = defaultdict(dict)
    windows = {}
    for i, sink in enumerate(SINKS):
        receipts = {(r["message_id"], r["packet_index"]): r["client_rx_ns"] for r in source
                    if r["receiver"] == str(i) and r["status"] == "received"}
        cap = [r for r in rows(sink+".csv") if r["coflow_id"] == coflow]
        if len(cap) != len(expected) or receipts.keys() != expected:
            raise ValueError(f"Incomplete {sink} sample")
        for r in cap:
            key = r["message_id"], r["packet_index"]
            if (receipts.get(key) != r["client_rx_ns"] or r["timestamp_source"] != "kernel_rx"
                    or r["receiver"] != str(i) or sink in arrivals[key]):
                raise ValueError(f"{sink} receipt/capture mismatch: {key}")
            arrivals[key][sink] = int(r["client_rx_ns"])
        for phase in ("before", "after"):
            f = folder / f"clocks-{phase}.json"
            if f.exists():
                windows[sink, phase] = clock_interval(json.loads(f.read_text())[sink])
    calibrated = all(windows.get((s,p)) for s in SINKS for p in ("before","after"))
    if calibrated:
        calibrated = all(windows[s,"before"][0] <= t <= windows[s,"after"][0]
                         and windows[s,"before"][0] < windows[s,"after"][0]
                         for triplet in arrivals.values() for s,t in triplet.items())
    output = []
    for m, p in sorted(expected, key=lambda k: tuple(map(int,k))):
        raw = arrivals[m,p]
        entry = dict(message_id=m, packet_index=p, raw_spread_ms=(max(raw.values())-min(raw.values()))/1e6)
        if calibrated:
            centers, lower, upper = [], [], []
            for sink, t in raw.items():
                b, a = windows[sink,"before"], windows[sink,"after"]
                weight = (t-b[0])/(a[0]-b[0])
                low = b[1]+weight*(a[1]-b[1])
                high = b[2]+weight*(a[2]-b[2])
                # Keep arithmetic relative to a common integer epoch.
                rel = t - min(raw.values())
                lower.append(rel+low)
                upper.append(rel+high)
                centers.append(rel+(low+high)/2)
            entry.update(estimated_spread_ms=(max(centers)-min(centers))/1e6,
                         low_ms=max(0,max(lower)-min(upper))/1e6,
                         high_ms=max(upper[i]-lower[j] for i in range(3) for j in range(3) if i!=j)/1e6)
        output.append(entry)
    with (folder / "arrival-spread.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,output[0].keys())
        w.writeheader()
        w.writerows(output)
    report = dict(coflow=coflow, matched_triplets=len(output), raw_spread_ms=stats([v["raw_spread_ms"] for v in output]),
                  clock_calibration="unavailable")
    if calibrated:
        report.update(clock_calibration="interpolated management-path offset intervals",
                      estimated_spread_ms=stats([v["estimated_spread_ms"] for v in output]),
                      estimated_upper_spread_ms=stats([v["high_ms"] for v in output]),
                      max_clock_interval_width_ms=max(v[2]-v[1] for v in windows.values())/1e6)
    tracefile = folder / "router-dequeue.log"
    report["dequeue_trace"] = "unavailable"
    if tracefile.exists():
        merged = folder / "dequeues.csv"
        # The endpoint's merge command opens its output exclusively.
        tmp = folder / ("merge-"+uuid.uuid4().hex+".csv")
        try:
            subprocess.run([sys.executable,str(BASE/"roles/source/disco_udp.py"),"merge","--interface","disco0",
                            "--receipts",str(folder/"source.csv"),"--kernel-log",str(tracefile),"--output",str(tmp)],check=True)
            tmp.replace(merged)
        finally:
            if tmp.exists():
                tmp.unlink()
        events = rows(merged.name)
        report.update(dequeue_trace=f"{len(events)} verified", router={})
        for i,sink in enumerate(SINKS):
            part = [r for r in events if r["receiver"]==str(i)]
            report["router"][sink] = dict(planned_hold_us=int(part[0]["planned_hold_us"]),
                first_packet_release_ms=stats([float(r["dequeue_from_anchor_us"])/1000 for r in part if r["packet_index"]=="0"]),
                all_packet_lateness_us=stats([float(r["dequeue_lateness_us"]) for r in part]))
    (folder/"timing-summary.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2))
    return report


def timing(delays, folder=None, compensate=True):
    token=uuid.uuid4().hex
    if folder is None:
        folder=Path("results")/(time.strftime("%Y%m%d-%H%M%S")+"-timing-"+token[:6])
    folder.mkdir(parents=True)
    print(f"Timing results: {folder.resolve()}",flush=True)
    work=remote(ROUTER,"mktemp -d /tmp/disco-timing.XXXXXXXX").strip()
    trace=shlex.quote(work+"/dequeue.log")
    guard="sudo -n bash -c "+shlex.quote((BASE/"timing-router.sh").read_text())+" bash "+trace
    clock="python3 -u -c "+shlex.quote((BASE/"timing-clock.py").read_text())
    with service("source",clock+" serve "+token,folder/"clock-source.log") as address:
        host,port=address.split()
        def calibrate(phase):
            def get(sink):
                try:
                    return json.loads(remote(sink,clock+" sample "+token+" "+shlex.quote(host)+" "+str(int(port)),timeout=15))
                except (RuntimeError,ValueError,subprocess.SubprocessError) as exc:
                    (folder/f"{sink}-clock-{phase}.log").write_text(str(exc))
                    return []
            with ThreadPoolExecutor(max_workers=3) as pool:
                samples=dict(zip(SINKS,pool.map(get,SINKS)))
            (folder/f"clocks-{phase}.json").write_text(json.dumps(samples))
        with service(ROUTER,guard,folder/"router-trace-setup.log") as ready:
            if ready!="READY":
                raise RuntimeError(f"Unexpected router startup response: {ready}")
            smoke(folder,delays,calibrate,compensate)
    with (folder/"source.csv").open(newline="") as f:
        coflow=int(next(csv.DictReader(f))["coflow_id"])
    remote(ROUTER,f"sudo -n grep -F 'disco dev=disco0 coflow={coflow} ' {trace}",log=folder/"router-dequeue.log")
    result=analyze(folder)
    if result["dequeue_trace"] != "720 verified":
        raise ValueError("Incomplete router trace")
    return result


def paired(delays):
    root = Path("results") / (time.strftime("%Y%m%d-%H%M%S") + "-paired-" + uuid.uuid4().hex[:6])
    root.mkdir(parents=True)
    print(f"Paired results: {root.resolve()}", flush=True)
    reference = delays.index(max(delays))
    with (root / "paired-summary.csv").open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["pair", "order", "zero_hold_p95_ms", "compensated_p95_ms",
                         "p95_reduction_ms", "p95_reduction_percent"])
        for pair in range(1, 4):
            modes = (False, True) if pair % 2 else (True, False)
            p95 = {}
            for enabled in modes:
                name = "compensated" if enabled else "zero-hold"
                folder = root / f"pair-{pair}-{name}"
                result = timing(delays, folder, enabled)
                expected = [(max(delays)-d)*1000 if enabled else 0 for d in delays]
                with (folder / "dequeues.csv").open(newline="") as f:
                    records = list(csv.DictReader(f))
                if len(records) != 720 or any(
                    int(r["reference_receiver"]) != reference
                    or int(r["planned_hold_us"]) != expected[int(r["receiver"])]
                    or r["qdisc_trace_status"] != "verified" for r in records
                ):
                    raise ValueError(f"{folder}: trace or hold configuration mismatch")
                if "estimated_spread_ms" not in result:
                    raise ValueError(f"{folder}: clock calibration missing for comparison")
                p95[enabled] = result["estimated_spread_ms"]["p95"]
            diff = p95[False] - p95[True]
            order = "zero-hold first" if not modes[0] else "compensated first"
            writer.writerow([pair, order, p95[False], p95[True], diff,
                             100 * diff / p95[False] if p95[False] else ""])
            out.flush()
            print(f"Pair {pair}: p95 {p95[False]:.3f} ms with zero holds, "
                  f"{p95[True]:.3f} ms with compensation", flush=True)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--analyze",type=Path,metavar="RESULT_FOLDER")
    actions.add_argument("--paired", action="store_true", help="run three paired zero-hold and compensated trials")
    parser.add_argument("--delays-ms",nargs=3,type=int,default=[15,30,50])
    args=parser.parse_args()
    try:
        if args.analyze:
            analyze(args.analyze)
        elif all(0<=n<=500 for n in args.delays_ms):
            preflight()
            if args.paired:
                paired(args.delays_ms)
            else:
                timing(args.delays_ms)
        else:
            parser.error("delays must be in 0..500 ms")
    except (ValueError,RuntimeError,OSError,subprocess.SubprocessError) as exc:
        sys.exit(f"FAIL: {exc}")
