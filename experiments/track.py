"""Refresh the local experiment ledger from the shared queue without submitting work."""

from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from tempfile import NamedTemporaryFile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
QUEUE = ROOT / "experiment-queue"
JOB_ID = re.compile(r"\d{8}-\d{6}-[a-f0-9]{8}")


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def link(path, label):
    relative = path.relative_to(ROOT).as_posix()
    return f"[{label}](../{relative})"


def describe(job, envelope):
    for filename, guide in (("saglu", "saglu"), ("gstreamer", "gstreamer")):
        path = job / (filename + ".json")
        if path.is_file():
            config = read(path)
            if filename == "saglu":
                case = config.get("case") or "default comparison"
                label = "SAGLU / " + case
                if case == "cpu-16":
                    label = "DISCO tracing / cpu-16"
                elif case.startswith("m1-"):
                    label = "Sender replay / " + case
            else:
                mode = "preflight" if config.get("preflight_only") else "smoke" if config.get("smoke") else "matched comparison"
                label = "GStreamer / " + mode
            return label, "comparisons/" + guide, path

    markers = (
        ("stress-cloudex", "CloudEx-style stress", "comparisons/cloudex"),
        ("equal-probe-budget", "Equal probe budget", "mechanisms/recovery"),
        ("paired-recovery", "Paired recovery", "mechanisms/recovery"),
        ("compare-app-intervals", "Application interval", "mechanisms/recovery"),
        ("compare-burst-rounds", "Rounds per burst", "mechanisms/recovery"),
        ("compare-burst-sizes", "Probe request size", "mechanisms/recovery"),
        ("scheduled-probes", "Scheduled probes", "mechanisms/recovery"),
    )
    for marker, label, guide in markers:
        if (job / (marker + ".json")).exists():
            return label, guide, envelope
    if envelope:
        profile = read(envelope).get("profile", "unknown")
        guide = "comparisons/cloudex" if profile == "two-probe" else "mechanisms/recovery"
        return profile, guide, envelope
    return "Unidentified request", "", None


def build():
    rows = []
    counts = Counter()
    for job in sorted(QUEUE.iterdir(), reverse=True):
        if not JOB_ID.fullmatch(job.name) or not job.is_dir():
            continue
        claimed = job / "claimed.json"
        queued = job / "queued.json"
        envelope = claimed if claimed.is_file() else queued if queued.is_file() else None
        state_file = job / "state.json"
        if state_file.is_file():
            status = read(state_file)["status"]
        elif claimed.is_file():
            status = "claimed"
        else:
            status = "queued" if queued.is_file() else "awaiting request"
        label, guide, settings = describe(job, envelope)
        test = f"[{label}]({guide}/README.md)" if guide else label
        output = ROOT / "results" / ("live-" + job.name)
        evidence = []
        if output.is_dir():
            evidence.append(link(output, "raw"))
            for filename, title in (("campaign.json", "campaign"), ("source-sha256.json", "source hashes")):
                path = output / filename
                if path.is_file():
                    evidence.append(link(path, title))
        request = link(settings, "request") if settings else "—"
        if (job / "console.log").is_file():
            request += " · " + link(job / "console.log", "log")
        state = link(state_file, status) if state_file.is_file() else status
        rows.append(f"| {link(job, job.name)} | {test} | {state} | {request} | {' · '.join(evidence) or '—'} |")
        counts[status] += 1

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    summary = ", ".join(f"{n} {status}" for status, n in sorted(counts.items()))
    return "\n".join([
        "# Experiment run tracker", "",
        f"Queue snapshot at {timestamp}. Requests recorded: {len(rows)}. {summary}.", "",
        "The state column records the worker's last update. A completed job can still miss a timing target. "
        "Open the campaign to inspect its arms and scores. The job folder includes option files alongside the request.", "",
        "Refresh with `python experiments/track.py` from the project root. [Browse experiments by question](README.md).", "",
        "| Job ID (newest first) | Test and code | Recorded state | Settings and log | Saved evidence |",
        "| --- | --- | --- | --- | --- |", *rows, "",
    ])


def main():
    page = build()
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=HERE, delete=False) as stream:
        path = Path(stream.name)
        try:
            stream.write(page)
            stream.close()
            path.replace(HERE / "RUNS.md")
        finally:
            path.unlink(missing_ok=True)
    print(f"Updated {HERE / 'RUNS.md'}")


if __name__ == "__main__":
    main()
