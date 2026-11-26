"""Match exact DISCO eligibility deadlines to Linux qdisc watchdog callbacks."""

import argparse
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


TRACE_EVENT = re.compile(
    r"\b(\d+)\.(\d+):\s+hrtimer_(start|expire_entry):\s+hrtimer=(\S+)(.*)"
)
WATCHDOG = re.compile(r"\bfunction=qdisc_watchdog(?:\s|\+|$)")


def watchdog_fires(lines):
    """Return exact watchdog deadlines and callback-entry timestamps in ns."""
    pending = {}
    fired = {}
    for line in lines:
        match = TRACE_EVENT.search(line)
        if match is None:
            continue
        seconds, fraction, event, timer, fields = match.groups()
        # Linux also emits hrtimer_cancel immediately before normal expiry.
        # Each actual rearm has its own hrtimer_start, which replaces this entry.
        if event == "start":
            pending.pop(timer, None)
            deadline = re.search(r"\bexpires=(\d+)\s+softexpires=(\d+)", fields)
            if WATCHDOG.search(fields) and deadline and deadline[1] == deadline[2]:
                pending[timer] = int(deadline[1])
            continue
        deadline = pending.pop(timer, None)
        if deadline is not None and WATCHDOG.search(fields):
            time_ns = int(seconds) * 1_000_000_000 + int(fraction[:9].ljust(9, "0"))
            fired.setdefault(deadline, []).append((timer, time_ns))
    return fired


def summarize(folder):
    with (folder / "watchdog-trace.txt").open() as stream:
        fires = watchdog_fires(stream)
    matched = []
    fields = ("message_id", "receiver", "eligible_ns", "watchdog_timer", "callback_ns", "dequeue_ns",
              "timer_lateness_ns", "callback_to_dequeue_ns", "status")
    counts = {"matched": 0, "unmatched": 0, "ambiguous": 0, "unverified": 0}
    with (folder / "metrics.groups.csv").open(newline="") as groups, (
        folder / "watchdog-timing.csv"
    ).open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for group in csv.DictReader(groups):
            row = {key: group[key] for key in ("message_id", "receiver", "eligible_ns", "dequeue_ns")}
            if group["trace_status"] != "verified":
                status = "unverified"
            else:
                eligible = int(row["eligible_ns"])
                dequeue = int(row["dequeue_ns"])
                # Tracefs can print the monotonic timestamp at microsecond resolution.
                candidates = [(timer, time) for timer, time in fires.get(eligible, ())
                              if eligible - 999 <= time <= dequeue]
                if len(candidates) == 1:
                    status = "matched"
                    timer, callback = candidates[0]
                    callback = max(callback, eligible)
                    row.update(watchdog_timer=timer, callback_ns=callback,
                               timer_lateness_ns=callback - eligible,
                               callback_to_dequeue_ns=dequeue - callback)
                    matched.append(row)
                else:
                    status = "ambiguous" if candidates else "unmatched"
            counts[status] += 1
            writer.writerow(dict(row, status=status))
    summary = {"counts": counts, "candidate_timers": sorted({row["watchdog_timer"] for row in matched})}
    for key in ("timer_lateness_ns", "callback_to_dequeue_ns"):
        if matched:
            samples = sorted(row[key] for row in matched)
            summary[key] = {"p50": samples[(len(samples) - 1) // 2],
                            "p95": samples[(95 * len(samples) - 1) // 100]}
    (folder / "watchdog-timing.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


def capture(folder, sender_args):
    roots = (Path("/sys/kernel/tracing"), Path("/sys/kernel/debug/tracing"))
    instances = next((root / "instances" for root in roots if (root / "instances").is_dir()), None)
    if instances is None:
        raise RuntimeError("Tracefs is unavailable. Mount tracefs in the Linux VM and retry.")
    # A tracefs instance uses mkdir/rmdir to create and tear down its kernel state.
    instance = Path(tempfile.mkdtemp(prefix="disco-watchdog-", dir=instances))
    try:
        (instance / "tracing_on").write_text("0")
        (instance / "trace_clock").write_text("mono")
        (instance / "buffer_size_kb").write_text("8192")
        for event in ("hrtimer_start", "hrtimer_expire_entry"):
            (instance / "events" / "timer" / event / "enable").write_text("1")
        (instance / "tracing_on").write_text("1")
        try:
            sender = Path(__file__).resolve().parents[3] / "run_sender.py"
            subprocess.run([sys.executable, str(sender), "--run", str(folder), *sender_args],
                           check=True)
        finally:
            (instance / "tracing_on").write_text("0")
            with (instance / "trace").open() as trace, (
                folder / "watchdog-trace.txt"
            ).open("x") as output:
                for line in trace:
                    output.write(line)
        for stats in (instance / "per_cpu").glob("cpu*/stats"):
            if re.search(r"(?m)^\s*(?:overrun|commit overrun|dropped events):\s*[1-9]\d*",
                         stats.read_text()):
                raise RuntimeError("The trace buffer lost events. Retry with fewer updates.")
    finally:
        instance.rmdir()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path)
    parser.add_argument("sender_args", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() != 0:
        parser.error("Run this with sudo inside the Linux VM.")
    folder = args.run.resolve()
    try:
        qdisc = json.loads((folder / "qdisc.json").read_text())
        if qdisc["mode"] != "disco" or not qdisc.get("trace", True):
            parser.error("Set up a fresh traced DISCO run first.")
        if any((folder / name).exists() for name in ("metrics.groups.csv", "watchdog-trace.txt")):
            parser.error("Use a fresh run directory.")
        sender_args = args.sender_args
        if sender_args[:1] == ["--"]:
            sender_args = sender_args[1:]
        capture(folder, sender_args)
        summarize(folder)
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
