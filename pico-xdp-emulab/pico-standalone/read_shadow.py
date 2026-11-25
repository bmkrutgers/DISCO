"""Example offline DISCO consumer for the PICO delay-vector interface."""
import argparse
import csv
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

from disco_holds import compute_holds


def read_shadow(folder):
    refs = Counter()
    holds_ms = defaultdict(list)
    resolved = 0
    with (folder / "delays.jsonl").open() as stream, (folder / "shadow-holds.csv").open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["session", "version", "reference", "reference_resolved", "sink", "delay_ms", "recommended_hold_ms"])
        for line in stream:
            event = json.loads(line)
            if event["schema"] != "pico.delay.v1":
                raise ValueError("Unsupported PICO delay schema")
            ref, holds = compute_holds(event["delay_ns"])
            certain = all(event["clock_low_ns"][ref] > high
                          for sink, high in event["clock_high_ns"].items() if sink != ref)
            resolved += int(certain)
            refs[ref] += 1
            for sink, ns in holds.items():
                holds_ms[sink].append(ns / 1e6)
                writer.writerow([event["session"], event["version"], ref, certain, sink,
                                 event["delay_ns"][sink]/1e6, ns/1e6])
    if not refs:
        raise ValueError("No complete vectors")
    print("Reference counts:", dict(refs))
    print("References separated by clock intervals:", resolved, "/", sum(refs.values()))
    print("Median recommended holds (ms):", {s: round(statistics.median(h), 3) for s, h in holds_ms.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    read_shadow(parser.parse_args().folder)
