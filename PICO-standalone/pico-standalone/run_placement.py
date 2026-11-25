"""Run the six before/after observer trials from the Ubuntu controller."""
import argparse
import csv
import json
import secrets
import shlex
import statistics
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from run_pico import BASE, calibrate, command, process, read_line


NAMES = ("sink-1", "sink-2", "sink-3")


def cases():
    for order, base in [("original", (15, 30, 50)), ("inverted", (50, 30, 15))]:
        for place in ("baseline", "before", "after"):
            pre = list(base)
            post = [0, 0, 0]
            if place == "before":
                pre[0] += 20
            if place == "after":
                post[0] = 20
            yield f"{order}-{place}", pre, post


def send(proc, value):
    proc.stdin.write((value + "\n").encode())
    proc.stdin.flush()


def open_worker(stack, inv, folder, node, script, *args, prefix=()):
    cmd = command(inv, node, script, *args)
    if prefix:
        cmd[-1] = shlex.join(prefix) + " " + cmd[-1]
    name = f"{node}-{args[0]}"
    return stack.enter_context(process(cmd, folder / (name + ".log")))


def ready(proc, label):
    if read_line(proc, 40, label) != "READY":
        raise ValueError(f"{label} startup failed")


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def bounds(t, b, a):
    if not b[0] <= t <= a[0] or a[0] == b[0]:
        raise ValueError("Timestamp outside clock calibration period")
    w = (t-b[0])/(a[0]-b[0])
    return [b[i]+w*(a[i]-b[i]) for i in (1,2)]


def score(records, arrivals, before, after):
    if [r["seq"] for r in records] != list(range(len(records))):
        raise ValueError("Duplicated or missing router update")
    expected = {str(i) for i in range(len(records))}
    if any(set(arrivals[name]) != expected for name in NAMES):
        raise ValueError("Missing or additional sink receipts. See raw trial files.")
    scored = []
    for prev, row in zip(records, records[1:]):
        seq, decision = row["seq"], row["decision_ns"]
        forecasts = row["forecast_ns"]
        if not forecasts or set(forecasts) != set(NAMES) or decision > min(row["tx_ns"].values()):
            raise ValueError(f"Incomplete or late forecast at {seq}")
        actual = {}
        part = []
        for name in NAMES:
            evidence = prev["observations"][name]
            if evidence["available_ns"] > decision or forecasts[name] != (evidence["low_ns"]+evidence["high_ns"])//2:
                raise ValueError(f"Forecast provenance mismatch at {seq} on {name}")
            tx, rx = row["tx_ns"][name], arrivals[name][str(seq)]
            rl, rh = bounds(tx, before["router-2"], after["router-2"])
            sl, sh = bounds(rx, before[name], after[name])
            low, high = rx-tx+sl-rh, rx-tx+sh-rl
            actual[name] = (low+high)/2
            part.append(dict(seq=seq, sink=name, forecast_ms=forecasts[name]/1e6,
                             actual_ms=actual[name]/1e6, actual_low_ms=low/1e6, actual_high_ms=high/1e6,
                             error_ms=(forecasts[name]-actual[name])/1e6,
                             evidence_age_ms=(decision-prev["tx_ns"][name])/1e6))
        pred_ref = max(NAMES, key=forecasts.get)
        actual_ref = max(NAMES, key=actual.get)
        for rec in part:
            name = rec["sink"]
            rec.update(pred_ref=pred_ref, actual_ref=actual_ref,
                       predicted_hold_ms=(forecasts[pred_ref]-forecasts[name])/1e6,
                       actual_hold_ms=(actual[actual_ref]-actual[name])/1e6)
        scored.extend(part)
    return scored


def switch_phases(rows, split):
    phases = {}
    for phase in ("baseline", "hidden"):
        part = [r for r in rows if r["sink"] == "sink-2" and r["phase"] == phase]
        if len(part) != split:
            raise ValueError(f"Unexpected update count in {phase}")
        phases[phase] = dict(updates=len(part),
            predicted=dict(Counter(r["pred_ref"] for r in part)),
            measured=dict(Counter(r["actual_ref"] for r in part)),
            wrong_slowest=sum(r["pred_ref"] != r["actual_ref"] for r in part),
            picked_3_when_2_slowest=sum(r["pred_ref"] == "sink-3" and r["actual_ref"] == "sink-2" for r in part),
            sink2_predicted_ms=statistics.median(r["forecast_ms"] for r in part),
            sink2_measured_ms=statistics.median(r["actual_ms"] for r in part))
    return phases


def trial(inv, folder, guard, server, clock_key, pre, post, count, switch_after=None):
    key = secrets.token_hex(16)
    ns = "pico-" + key[:8]
    settings = dict(pre_ms=pre, post_ms=post, order=NAMES)
    if switch_after is not None:
        settings["change"] = dict(first_update=switch_after+1, sink="sink-2", post_ms=30)
    save(folder/"settings.json", settings)
    send(guard, json.dumps(pre))
    ready(guard, "router queues")
    records, arrivals, sinks, links = [], {}, {}, {}
    with ExitStack() as stack:
        for i, name in enumerate(NAMES, 1):
            p = inv["paths"][name]
            net = open_worker(stack, inv, folder, name, "placement_net.py", "edge", ns,
                              str(post[i-1]), str(i), prefix=("sudo","-n"))
            ready(net, name+" final link")
            links[name] = net
            endpoint = f"198.18.{i}.2"
            sinks[name] = open_worker(stack, inv, folder, name, "placement_flow.py", "sink", key,
                                      endpoint, prefix=("sudo","-n","ip","netns","exec",ns))
            ready(sinks[name], name+" scorer")
            obs = open_worker(stack, inv, folder, name, "placement_flow.py", "observer", key,
                              p["sink_ip"], p["router_ip"], endpoint)
            ready(obs, name+" observer")
        before = calibrate(inv, clock_key, server, folder, "before")
        src_ip = inv.get("source_ip", "10.237.0.1")
        router_ip = inv.get("router_ingress", "10.237.0.2")
        router = open_worker(stack, inv, folder, "router-2", "placement_flow.py", "router", key, str(count))
        send(router, json.dumps(dict(paths=inv["paths"], offsets=before, source_ip=src_ip, router_ingress=router_ip)))
        ready(router, "router publisher")
        source = open_worker(stack, inv, folder, "source", "placement_flow.py", "source",
                             key, str(count), src_ip, router_ip,
                             *([str(switch_after)] if switch_after is not None else []))
        with (folder/"forecasts.jsonl").open("w") as output:
            for seq in range(count+1):
                line = read_line(router, 30, f"update {seq}")
                print(line, file=output, flush=True)
                records.append(json.loads(line))
                if seq == switch_after:
                    if records[-1]["seq"] != switch_after:
                        raise ValueError("Unexpected update at switch boundary")
                    send(links["sink-2"], "30")
                    ready(links["sink-2"], "sink-2 last-hop change")
                    send(source, "CONTINUE")
        if source.wait(timeout=15) or router.wait(timeout=10):
            raise RuntimeError("Source or router failed. See trial logs.")
        after = calibrate(inv, clock_key, server, folder, "after")
        for name, sink in sinks.items():
            send(sink, "FETCH")
            arrivals[name] = json.loads(read_line(sink, 15, name+" ground truth"))
            save(folder/(name+"-receipts.json"), arrivals[name])
    shifts = [n for n in before if max(before[n][1],after[n][1]) > min(before[n][2],after[n][2])]
    save(folder/"clock-audit.json", dict(before=before, after=after, disjoint=shifts))
    rows = score(records, arrivals, before, after)
    if switch_after is not None:
        for row in rows:
            row["phase"] = "baseline" if row["seq"] <= switch_after else "hidden"
    with (folder/"scores.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, rows[0])
        writer.writeheader()
        writer.writerows(rows)
    result = dict(clock_shifts=shifts, updates=count)
    if switch_after is not None:
        result["phases"] = switch_phases(rows, switch_after)
    for name in NAMES:
        sub = [r for r in rows if r["sink"] == name]
        result[name] = {k:statistics.median(r[k] for r in sub) for k in
                        ("forecast_ms","actual_ms","error_ms","predicted_hold_ms","actual_hold_ms")}
    result["predicted_references"] = dict(Counter(r["pred_ref"] for r in rows if r["sink"] == NAMES[0]))
    result["observed_references"] = dict(Counter(r["actual_ref"] for r in rows if r["sink"] == NAMES[0]))
    save(folder/"summary.json", result)
    return result


def experiment(inv, folder, count, hidden_switch=False):
    if set(inv["paths"]) != set(NAMES):
        raise ValueError("Expected sink-1, sink-2, and sink-3")
    key = secrets.token_hex(16)
    summaries = {}
    with ExitStack() as stack:
        clock = open_worker(stack, inv, folder, "source", "clock.py", "serve", key)
        server = read_line(clock, 30, "source clock").split()
        guard = open_worker(stack, inv, folder, "router-2", "placement_net.py", "router",
                            *(inv["paths"][s]["router_ip"] for s in NAMES), prefix=("sudo","-n"))
        save(folder/"original-queues.json", json.loads(read_line(guard, 30, "queue snapshot")))
        if hidden_switch:
            print(f"Running {count} baseline updates then {count} hidden-delay updates ...", flush=True)
            result = trial(inv, folder, guard, server, key, [15,30,50], [0,0,0], 2*count, switch_after=count)
            for phase, s in result["phases"].items():
                print(f"{phase}: PICO picked {s['predicted']}; measured slowest {s['measured']}; "
                      f"wrong slowest {s['wrong_slowest']}/{s['updates']}; "
                      f"sink-2 predicted {s['sink2_predicted_ms']:.2f} ms, measured {s['sink2_measured_ms']:.2f} ms")
            if result["clock_shifts"]:
                raise SystemExit(f"Review clock interval shifts: {result['clock_shifts']}")
            print("Clock interval shifts: []")
            return
        for label, pre, post in cases():
            sub = folder/label
            sub.mkdir()
            print(f"Running {label} ...", flush=True)
            result = trial(inv, sub, guard, server, key, pre, post, count)
            summaries[label] = result
            save(folder/"summary.json", summaries)
            s = result["sink-1"]
            print(f"Sink-1 median: PICO {s['forecast_ms']:.2f} ms, sink {s['actual_ms']:.2f} ms. "
                  f"Reference counts {result['predicted_references']}; clock shifts {result['clock_shifts']}", flush=True)
    for order in ("original","inverted"):
        baseline = summaries[order+"-baseline"]["sink-1"]
        for place in ("before","after"):
            row = summaries[order+"-"+place]["sink-1"]
            print(f"{order} {place}: change vs baseline, PICO {row['forecast_ms']-baseline['forecast_ms']:+.2f} ms, "
                  f"sink {row['actual_ms']-baseline['actual_ms']:+.2f} ms")
    if any(s["clock_shifts"] for s in summaries.values()):
        raise SystemExit("All trials collected. Review flagged clock shifts in summary.json.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, default=BASE/"emulab.json")
    parser.add_argument("--rounds", type=int, choices=range(2,151), metavar="2..150", default=30)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--hidden-switch", action="store_true", help="add 30 ms behind sink-2's observer during one run; --rounds is updates per phase")
    args = parser.parse_args()
    prefix = "hidden-switch-" if args.hidden_switch else "placement-"
    folder = args.output or Path("results")/(prefix+time.strftime("%Y%m%d-%H%M%S")+"-"+secrets.token_hex(3))
    folder.mkdir(parents=True, exist_ok=False)
    print("Results:", folder.resolve(), flush=True)
    experiment(json.loads(args.inventory.read_text()), folder, args.rounds, args.hidden_switch)
