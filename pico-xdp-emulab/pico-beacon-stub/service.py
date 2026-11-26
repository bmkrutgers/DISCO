"""Burst-calibrated PICO measurement and causal persistence forecasts."""
from contextlib import ExitStack
import itertools
import json
import statistics
import tempfile
import shutil
import sys
import time
from pathlib import Path

from router import capture, forward_bounds
from disco_holds import compute_holds
from pico import snapshot


def forecast(rows, roles, seq, decision, session, version, max_age_ns):
    latest = {}
    for row in rows:
        if row["seq"] != seq or row["status"] != "ok":
            continue
        sent = row["tx_router_ns"]
        if decision - sent > max_age_ns:
            continue
        low = round(row["forward_low_ms"] * 1e6)
        high = round(row["forward_high_ms"] * 1e6)
        latest[row["sink"]] = dict(status="ok", tx_ns=sent, available_ns=row["reply_router_ns"],
                                   low_ns=low, high_ns=high, estimate_ns=(low + high)//2)
    if set(latest) != set(roles):
        return None
    vector = snapshot(latest, decision, version, session)
    if vector is None:
        return None
    reference, holds = compute_holds(vector["delay_ns"])
    low, high = vector["clock_low_ns"], vector["clock_high_ns"]
    pairs = []
    for a, b in itertools.combinations(sorted(roles), 2):
        faster = a if high[a] < low[b] else b if high[b] < low[a] else None
        pairs.append(dict(a=a, b=b, faster=faster))
    resolved = all(low[reference] > high[r] for r in roles if r != reference)
    vector.update(source_seq=seq, clock="CLOCK_MONOTONIC", predictor="last-observation",
                  expires_router_ns=min(r["tx_ns"] for r in latest.values()) + max_age_ns,
                  pairs=pairs, reference=reference if resolved else None,
                  hold_ns=holds if resolved else None)
    return vector


def evaluate(rows, prior, frozen=None):
    errors, baseline_errors = [], []
    for row in rows:
        sent = row["tx_router_ns"]
        if (row["status"] != "ok" or prior is None or
                not prior["decision_router_ns"] <= sent <= prior["expires_router_ns"]):
            continue
        predicted = prior["delay_ns"][row["sink"]] / 1e6
        error = predicted - row["forward_mid_ms"]
        row.update(prediction_version=prior["version"], prediction_ms=predicted,
                   prediction_error_ms=error)
        errors.append(abs(error))
        if frozen is not None:
            baseline = frozen[row["sink"]] / 1e6
            row["baseline_ms"] = baseline
            baseline_errors.append(abs(baseline - row["forward_mid_ms"]))
    return dict(scored=len(errors), total=len(rows),
                mae_ms=statistics.mean(errors) if errors else None,
                frozen_mae_ms=statistics.mean(baseline_errors) if baseline_errors else None)


class ReferenceWatch:
    """Withdraw on two adjacent beacon rounds in which a held path exceeds the reference."""

    def __init__(self, prior, withdraw):
        self.prior = prior
        self.withdraw = withdraw
        self.bounds = {}
        self.crossings = {}
        self.trigger = None

    def reply(self, role, seq, sent, rx, seen, calibration):
        v = self.prior
        if (self.trigger or not calibration or not v or not v['reference'] or
                not v['decision_router_ns'] <= sent <= seen <= v['expires_router_ns'] or
                seq <= v['source_seq']):
            return
        # Only the opening clock exchange exists at reply time. The next full
        # forecast still uses both calibrations before assigning new holds.
        bounds = forward_bounds(sent, rx, seen, calibration, calibration)
        if bounds is None:
            return
        group = self.bounds.setdefault(seq, {})
        group[role] = bounds
        ref = v['reference']
        if ref not in group:
            return
        for sink, (low, _) in group.items():
            if v['hold_ns'][sink] <= 0 or low <= group[ref][1]:
                continue
            crossed = self.crossings.setdefault(sink, {})
            crossed[seq] = low - group[ref][1]
            for adjacent in (seq - 1, seq + 1):
                if adjacent in crossed:
                    self.trigger = dict(version=v['version'], reference=ref, sink=sink,
                                        sequences=sorted((seq, adjacent)), evidence_ns=seen,
                                        min_separation_ns=min(crossed[seq], crossed[adjacent]))
                    self.withdraw(self.trigger)
                    return


def events(cfg, *, withdraw=None, on_continuous_reply=None):
    paths = cfg["paths"]
    token = bytes.fromhex(cfg["session"])
    first_seq, version, prior, frozen = 0, 0, None, None
    with ExitStack() as stack:
        stream = None
        if cfg.get('continuous_probing'):
            from continuous import reports
            stream = reports(cfg, on_continuous_reply)
            stack.callback(stream.close)
        for burst in range(cfg["bursts"]):
            if stream is None:
                watch = ReferenceWatch(prior, withdraw) if withdraw is not None and prior else None
                options = {'on_reply': watch.reply} if watch else {}
                if 'burst_request_bytes' in cfg:
                    options['request_bytes'] = cfg['burst_request_bytes']
                report = capture(paths, token, cfg["rounds"], cfg["hz"], first_seq=first_seq, **options)
                if watch and watch.trigger:
                    report['withdrawal'] = watch.trigger
            else:
                report = next(stream)
            first_seq += cfg["rounds"]
            score = evaluate(report["samples"], prior, frozen)
            decision = time.monotonic_ns()
            prior = forecast(report["samples"], paths, first_seq-1, decision, cfg["session"],
                             version+1, cfg["max_age_ms"]*10**6)
            if cfg.get('scheduled_probes') and any(r['status'] != 'ok' for r in report['samples']):
                prior = None
            if prior:
                version += 1
                if frozen is None:
                    frozen = prior["delay_ns"].copy()
            yield dict(burst=burst, session=cfg["session"], forecast=prior, score=score,
                       decision_router_ns=decision, **report)


def main(cfg):
    folder = Path(cfg["feed_dir"]).expanduser() / cfg["session"]
    folder.mkdir(parents=True, exist_ok=False)
    latest = folder/"latest.json"
    def publish(status, vector=None):
        temp = latest.with_suffix(".tmp")
        temp.write_text(json.dumps(dict(session=cfg["session"], status=status, vector=vector)))
        start = time.monotonic_ns()
        temp.replace(latest)
        return start, time.monotonic_ns()
    publish("warming")
    try:
        with ExitStack() as changes:
            marker = None
            archive = (changes.enter_context(tempfile.TemporaryFile(mode='w+t'))
                       if cfg.get('continuous_probing') else None)
            for event in events(cfg):
                vector = event["forecast"]
                start, end = publish("ready" if vector else "unavailable", vector)
                if cfg.get("inversion"):
                    event.update(published_start_ns=start, published_end_ns=end, inversion=marker)
                print(json.dumps(event, allow_nan=False), file=archive or sys.stdout, flush=archive is None)
                if cfg.get("inversion") and event["burst"] + 1 == cfg["bursts"] // 2:
                    from inversion import invert
                    if not vector or vector["reference"] != "sink-3" or end > vector["expires_router_ns"]:
                        raise RuntimeError("Expected a fresh sink-3 baseline before changing delay")
                    marker = changes.enter_context(invert(cfg["paths"]))
            if archive:
                publish('stopped', None)
                archive.seek(0)
                shutil.copyfileobj(archive,sys.stdout)
    finally:
        publish("stopped")
