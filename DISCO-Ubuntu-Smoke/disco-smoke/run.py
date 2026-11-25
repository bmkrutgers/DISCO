#!/usr/bin/env python3
"""Deploy and smoke-test the five-node DISCO experiment from an Ubuntu VM."""
import argparse
import csv
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor


BASE = Path(__file__).resolve().parent
HOSTS = {
    "router-2": ("pc554.emulab.net", 28642),
    "source": ("pc427.emulab.net", 22),
    "sink-1": ("pc506.emulab.net", 22),
    "sink-2": ("pc434.emulab.net", 22),
    "sink-3": ("pc417.emulab.net", 22),
}
SINKS = ("sink-1", "sink-2", "sink-3")
ROUTER = "router-2"
COUNTERS = "sudo -n env LC_ALL=C tc -s qdisc show dev disco0"


def ssh(role, command):
    host, port = HOSTS[role]
    options = ["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12",
               "-o", "StrictHostKeyChecking=accept-new", "-o", "ServerAliveInterval=15",
               "-o", "ServerAliveCountMax=3", "-p", str(port)]
    if os.environ.get("DISCO_SSH_KEY"):
        options += ["-o", "IdentitiesOnly=yes", "-i", os.environ["DISCO_SSH_KEY"]]
    target = os.environ.get("DISCO_USER", "bmkiitm") + "@" + host
    return ["ssh", *options, target, "bash -c " + shlex.quote(command)]


def remote(role, command, payload=None, timeout=60, log=None):
    p = subprocess.run(ssh(role, command), input=payload or b"", stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, timeout=timeout)
    out = p.stdout.decode(errors="replace")
    err = p.stderr.decode(errors="replace")
    if log:
        log.write_text(out + err)
    if p.returncode:
        raise RuntimeError(f"{role}: {command}\n{(out + err)[-3500:]}")
    return out


def preflight():
    for role in HOSTS:
        if role == ROUTER:
            ips = ["10.237.0.2"] + [f"10.237.{i}.1" for i in range(1, 4)]
        elif role == "source":
            ips = ["10.237.0.1"]
        else:
            ips = [f"10.237.{role[-1]}.2"]
        checks = ["set -e", "test \"$(uname -s)\" = Linux", "sudo -n true", "command -v ip >/dev/null"]
        if role == ROUTER:
            checks.append("command -v apt-get >/dev/null")
        else:
            checks.append("python3 -c 'import sys; assert sys.version_info >= (3,8), sys.version'")
        for addr in ips:
            checks.append(f"ip -o -4 addr show to {addr}/32 | grep -q . || "
                          f"{{ echo 'Missing experiment address {addr}'; exit 1; }}")
        checks.append("uname -r")
        kernel = remote(role, "; ".join(checks)).strip()
        print(f"{role}: SSH, sudo and experiment IPs OK (kernel {kernel})", flush=True)


def deploy(folder):
    for role in HOSTS:
        print(f"Uploading and configuring {role} ...", flush=True)
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            for p in sorted((BASE / "roles" / role).iterdir()):
                if p.is_file():
                    header = archive.gettarinfo(str(p), arcname=p.name)
                    header.mode = 0o755 if p.name in ("setup.sh", "receive", "send", "disco-delay") else 0o644
                    with p.open("rb") as f:
                        archive.addfile(header, f)
        remote(role, "set -e; sudo -n mkdir -p /local/disco; "
               "sudo -n tar -xzmf - --no-same-owner -C /local/disco; "
               "sudo -n bash /local/disco/setup.sh", buffer.getvalue(),
               timeout=1200, log=folder / (role + "-setup.log"))


def queue_packets(stats):
    for section in re.split(r"(?m)(?=^qdisc )", stats):
        if section.startswith("qdisc disco "):
            match = re.search(r"\bSent\s+\d+\s+bytes\s+(\d+)\s+pkt", section)
            if match:
                return int(match[1])
    raise ValueError("Missing DISCO packet counter on disco0. Run deploy and check router-2-setup.log.")


def receiver(role, work, folder, ready):
    command = f"cd {work} && exec /local/disco/receive --output {role}.csv --duration-s 35"
    with (folder / (role + ".log")).open("w") as log:
        with subprocess.Popen(ssh(role, command), stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
            for line in proc.stdout:
                log.write(line)
                log.flush()
                if f"listening on 10.237.{role[-1]}.2:49002" in line:
                    ready.set()
            if proc.wait():
                raise RuntimeError(f"{role} receiver failed. See {log.name}")


def collect(work, folder):
    files = {"source": ["source.csv", "source.manifest.csv"]}
    files.update({sink: [sink + ".csv", sink + ".capture.json"] for sink in SINKS})
    errors = []
    for role, names in files.items():
        for name in names:
            try:
                data = remote(role, f"cat {work}/{name}")
                (folder / name).write_text(data)
            except (RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
    return errors


def verify(folder, delta):
    def read_rows(name):
        with (folder / name).open(newline="") as f:
            return list(csv.DictReader(f))
    rows = read_rows("source.csv")
    coflows = {r["coflow_id"] for r in rows}
    if len(coflows) != 1:
        raise ValueError("Expected one coflow in the source report")
    expected = {(str(m), str(p)) for m in range(1, 81) for p in range(3)}
    passed = delta >= 720
    for i, sink in enumerate(SINKS):
        receipts = [r for r in rows if r["receiver"] == str(i) and r["status"] == "received"]
        capture = [r for r in read_rows(sink + ".csv") if r["coflow_id"] in coflows and r["receiver"] == str(i)]
        meta = json.loads((folder / (sink + ".capture.json")).read_text())
        def complete(records):
            return len(records) == 240 and {(r["message_id"], r["packet_index"]) for r in records} == expected
        passed &= (complete(receipts) and complete(capture) and meta["status"] == "closed"
                   and meta["receipt_send_errors"] == 0)
        print(f"{sink}: {len(receipts)}/240 receipts, {len(capture)}/240 captured")
    print(f"router-2: DISCO forwarded {delta} packets during the test")
    if not passed:
        raise ValueError("Smoke test failed. Inspect the CSVs, receiver logs and router counters.")
    print("PASS")


def smoke(folder, delays, sample_clocks=None, compensate=True):
    work = "/tmp/disco-" + uuid.uuid4().hex
    for role in ("source", *SINKS):
        remote(role, f"mkdir -m 700 {work}")
    for i, delay in enumerate(delays, 1):
        remote(ROUTER, f"sudo -n /usr/local/sbin/disco-delay {i} {delay}",
               log=folder / f"delay-sink-{i}.txt")
    before = queue_packets(remote(ROUTER, COUNTERS, log=folder / "router-before.txt"))
    if sample_clocks:
        sample_clocks("before")
    errors = []
    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            active = []
            for sink in SINKS:
                event = threading.Event()
                active.append((sink, event, pool.submit(receiver, sink, work, folder, event)))
            deadline = time.monotonic() + 18
            for sink, event, future in active:
                while not event.wait(0.1):
                    if future.done():
                        future.result()
                        raise RuntimeError(f"{sink} receiver exited before binding")
                    if time.monotonic() > deadline:
                        raise RuntimeError(f"{sink} did not bind within 18s. See {sink}.log")
            path_us = " ".join(str(value * 1000) for value in delays)
            print(f"Three sinks listening. Sending 80 updates, path estimates {path_us} us.", flush=True)
            # The endpoint's existing 'fq' mode sets the wire holds to zero.
            # Both conditions forward through the same DISCO leaf.
            mode = "disco" if compensate else "fq"
            remote("source", f"cd {work} && /local/disco/send --mode {mode} --path-us {path_us} "
                   "--updates 80 --packets 3 --output source.csv", timeout=25, log=folder / "source.log")
            if sample_clocks:
                sample_clocks("after")
            for _, _, future in active:
                future.result()
    finally:
        errors = collect(work, folder)
        for error in errors:
            print(error, file=sys.stderr)
    after = queue_packets(remote(ROUTER, COUNTERS, log=folder / "router-after.txt"))
    if errors:
        raise ValueError(f"Incomplete result download. Remote captures: {work}")
    verify(folder, after - before)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "deploy", "smoke", "all"], default="all", nargs="?")
    parser.add_argument("--delays-ms", nargs=3, type=int, default=[15, 30, 50], metavar=("S1", "S2", "S3"))
    args = parser.parse_args()
    if any(d < 0 or d > 500 for d in args.delays_ms):
        parser.error("use 0..500 ms per sink for this smoke test")
    preflight()
    if args.action == "check":
        return
    folder = Path("results") / (time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6])
    folder.mkdir(parents=True)
    print(f"Results: {folder.resolve()}", flush=True)
    if args.action in ("all", "deploy"):
        deploy(folder)
    if args.action in ("all", "smoke"):
        smoke(folder, args.delays_ms)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"FAIL: {exc}")
