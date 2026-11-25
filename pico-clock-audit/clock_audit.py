"""Collect Linux clock evidence over SSH. Run with --help for controller options."""
import argparse
import concurrent.futures
import datetime
import json
import os
import re
import socket
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path


ROLES = ("router-2", "sink-1", "sink-2")
NS = 1_000_000_000


def inventory(manifest):
    nodes = {}
    for node in ET.parse(manifest).getroot().findall("{*}node"):
        role = node.get("client_id")
        if role not in ROLES:
            continue
        manager = node.get("component_manager_id")
        logins = {(entry.get("hostname"), int(entry.get("port", "22")))
                  for entry in node.findall("{*}services/{*}login") if entry.get("hostname")}
        if not manager or len(logins) != 1 or role in nodes:
            raise ValueError(f"{role} needs one allocated SSH endpoint and one aggregate")
        host, port = logins.pop()
        nodes[role] = dict(host=host, port=port, manager=manager)
    if set(nodes) != set(ROLES):
        raise ValueError(f"Expected {', '.join(ROLES)} in the allocation manifest")
    return nodes


def command(*args):
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=2)
        return {"status": p.returncode, "output": (p.stdout + p.stderr).strip()}
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"error": str(exc)}


def clock_pair():
    # UTC here is the host's CLOCK_REALTIME reading. Its GNSS accuracy is separate.
    triples = []
    for _ in range(8):
        before = time.monotonic_ns()
        utc = time.time_ns()
        after = time.monotonic_ns()
        triples.append((after - before, before, utc, after))
    width, before, utc, after = min(triples)
    return dict(monotonic_before_ns=before, realtime_ns=utc, monotonic_after_ns=after,
                realtime_minus_monotonic_ns=utc - (after + before) // 2,
                read_bracket_ns=width)


def pulses():
    result = {}
    for device in Path("/sys/class/pps").glob("pps*"):
        try:
            result[device.name] = (device / "assert").read_text().strip()
        except OSError as exc:
            result[device.name] = {"error": str(exc)}
    return result


def sample_node(seconds):
    devices = sorted(str(p) for pattern in ("pps*", "ptp*") for p in Path("/dev").glob(pattern))
    data = dict(host=socket.gethostname(), devices=devices, samples=[], timing_status=[])
    start = time.monotonic()
    next_status = start
    while time.monotonic() - start < seconds:
        sample = clock_pair()
        sample["pps_assert"] = pulses()
        data["samples"].append(sample)
        now = time.monotonic()
        if now >= next_status:
            data["timing_status"].append(dict(monotonic_ns=time.monotonic_ns(),
                sources=command("chronyc", "-n", "sources"),
                tracking=command("chronyc", "-n", "tracking"),
                ptp=command("pmc", "-u", "-b", "0", "GET TIME_STATUS_NP",
                            "GET TIME_PROPERTIES_DATA_SET", "GET PORT_DATA_SET")))
            next_status = now + 10
        time.sleep(min(0.25, max(0, start + seconds - time.monotonic())))
    data["last_clock_pair"] = clock_pair()
    return data


def pps_summary(samples):
    # LinuxPPS assert is Unix seconds.nanoseconds#sequence. Phase wraps at half a second.
    edges = {}
    for sample in samples:
        for dev, raw in sample["pps_assert"].items():
            match = re.fullmatch(r"(\d+)\.(\d{9})#(\d+)", str(raw))
            if match:
                second, ns, sequence = map(int, match.groups())
                if second:
                    edges.setdefault(dev, {})[(second, sequence)] = min(ns, NS - ns)
    summary = {}
    for dev, values in edges.items():
        seq = sorted({number for _, number in values})
        summary[dev] = dict(unique_edges=len(values),
                            unobserved_sequence_numbers=sum(b - a - 1 for a, b in zip(seq, seq[1:])),
                            max_abs_phase_to_nearest_second_ns=max(values.values()))
    return summary


def collect(node, user, seconds):
    args = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-p", str(node["port"])]
    key = os.getenv("PICO_SSH_KEY") or os.getenv("DISCO_SSH_KEY")
    if key:
        args.extend(["-i", key, "-o", "IdentitiesOnly=yes"])
    args.extend(["--", f"{user}@{node['host']}", f"python3 - --sample-node {seconds}"])
    p = subprocess.run(args, input=Path(__file__).read_text(encoding="utf-8"),
                       capture_output=True, text=True, timeout=seconds + 35)
    if p.returncode:
        raise ValueError(p.stderr.strip() or f"SSH exit {p.returncode}")
    data = json.loads(p.stdout)
    data["pps_summary"] = pps_summary(data["samples"])
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--user", default=os.getenv("USER") or os.getenv("USERNAME"))
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--inventory-only", action="store_true")
    args = parser.parse_args()
    if args.seconds < 1:
        parser.error("--seconds must be positive")
    nodes = inventory(args.manifest)
    for role in ROLES:
        print(role, nodes[role]["host"], nodes[role]["manager"], flush=True)
    if len({node["manager"] for node in nodes.values()}) != 3:
        raise SystemExit("Three different aggregates are needed for this three-site run.")
    if args.inventory_only:
        return
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d-%H%M%S-%f")
    output = args.output or Path("results") / ("clock-" + stamp)
    output.mkdir(parents=True, exist_ok=False)
    (output / "inventory.json").write_text(json.dumps(nodes, indent=2))
    failed = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        jobs = {pool.submit(collect, node, args.user, args.seconds): role for role, node in nodes.items()}
        for job in concurrent.futures.as_completed(jobs):
            role = jobs[job]
            try:
                data = job.result()
                print(role, len(data["samples"]), "clock samples; PPS:", data["pps_summary"], flush=True)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                data = dict(error=str(exc))
                failed.append(role)
            (output / (role + ".json")).write_text(json.dumps(data, indent=2))
    print("Evidence directory:", output.resolve())
    if failed:
        raise SystemExit("Collection failed on " + ", ".join(failed))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--sample-node":
        print(json.dumps(sample_node(int(sys.argv[2]))))
    else:
        main()
