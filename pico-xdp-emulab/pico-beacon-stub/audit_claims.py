"""Compare optional application delay claims with the operator's XDP measurements."""
import argparse
import json
from collections import Counter
from pathlib import Path


def classify(claim, evidence, seen):
    if not isinstance(claim, dict):
        return "invalid"
    session, sink, seq = (claim.get(k) for k in ("session", "sink", "seq"))
    value = claim.get("claimed_forward_ns")
    if (not isinstance(session, str) or not isinstance(sink, str)
            or type(seq) is not int or seq < 0 or type(value) is not int):
        return "invalid"
    key = (session, sink, seq)
    if key in seen:
        return "duplicate"
    seen.add(key)
    row = evidence.get(key)
    if row is None or row["status"] != "ok":
        return "unverifiable"
    low = round(row["forward_low_ms"]*1e6)
    high = round(row["forward_high_ms"]*1e6)
    return "consistent" if low <= value <= high else "inconsistent"


def audit(folder, claims):
    evidence = {}
    with (folder/"observations.jsonl").open() as f:
        for line in f:
            event = json.loads(line)
            for row in event["samples"]:
                key = event["session"], row["sink"], row["seq"]
                if key in evidence:
                    raise ValueError("Duplicate trusted measurement")
                evidence[key] = row
    seen, counts = set(), Counter()
    with claims.open() as f:
        for n, line in enumerate(f, 1):
            try:
                claim = json.loads(line)
            except ValueError:
                claim = None
            status = classify(claim, evidence, seen)
            counts[status] += 1
            print(json.dumps(dict(line=n, verdict=status)))
    return counts


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("run", type=Path)
    p.add_argument("claims", type=Path, help="JSON lines: session, sink, seq, claimed_forward_ns")
    args = p.parse_args()
    counts = audit(args.run, args.claims)
    raise SystemExit(0 if counts and set(counts) == {"consistent"} else 1)
