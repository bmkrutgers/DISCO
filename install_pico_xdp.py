"""Install or update the PICO experiment sources. Python 3.8+."""
import argparse
import hashlib
import os
from pathlib import Path
import sys
import tempfile
import uuid

FILES = {
'pico-beacon-stub/continuous.py': r'''"""Continuous UDP beacons with independent management-clock sampling."""
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import queue
import select
import socket
import threading
import time

from router import BEACON, beacon_sockets, calibrate, forward_bounds, send_round


class ProbeGroup:
    def __init__(self, before):
        self.before = before
        self.sent = {}
        self.replies = {}
        self.last_ingress = {}

    def ready(self, after):
        return (len(self.replies) == len(self.sent) and
                all(after[r] and after[r]['t2'] >= rx for r,rx in self.last_ingress.items()))

    def report(self, after, age_limit):
        rows = []
        for (seq,role),(tx,a) in self.sent.items():
            row = dict(sink=role, seq=seq, tx_router_ns=tx, status='missing')
            reply = self.replies.get((seq,role))
            if reply:
                rx,seen = reply
                b = after[role]
                row.update(ingress_sink_ns=rx, reply_router_ns=seen, status='clock-inconsistent')
                if a and b and 0 <= tx-a['t4'] <= age_limit and a['t3'] <= rx <= b['t2']:
                    bounds = forward_bounds(tx, rx, seen, a,b)
                    if bounds:
                        lo,hi = bounds
                        row.update(status='ok', forward_low_ms=lo/1e6, forward_high_ms=hi/1e6,
                                   forward_mid_ms=(lo+hi)/2e6)
                        if a != self.before[role]:
                            row['opening_clock'] = a
            rows.append(row)
        return dict(samples=rows, clock_before=self.before, clock_after=after)


def reports(cfg, on_reply=None):
    paths = cfg['paths']
    token = bytes.fromhex(cfg['session'])
    rounds = cfg['rounds']
    interval = round(1e9 / cfg['hz'])
    age_limit = cfg['max_age_ms'] * 1_000_000
    output = queue.Queue(maxsize=256)
    stopped = threading.Event()
    initialized = threading.Event()
    clocks = {}

    def sample_clocks():
        nonlocal clocks
        with ThreadPoolExecutor(max_workers=len(paths)) as pool:
            while not stopped.is_set():
                start = time.monotonic()
                jobs = {r:pool.submit(calibrate, token, p['control'], required=False)
                        for r,p in paths.items()}
                fresh = {r:f.result()[0] for r,f in jobs.items()}
                # Install one immutable snapshot; the probe thread never waits for a sweep.
                clocks = fresh
                initialized.set()
                stopped.wait(max(0, start + .05 - time.monotonic()))

    def pump():
        with ExitStack() as stack:
            socks = beacon_sockets(stack, paths)
            grouped = all('priority_slot' in path for path in paths.values())
            while not initialized.wait(.05):
                if stopped.is_set():
                    return
            if cfg.get('scheduled_probes'):
                from pico_scheduled_probes import pump as scheduled_pump
                return scheduled_pump(cfg, socks, lambda: clocks, stopped, output, on_reply)
            pending = OrderedDict()
            seq = 0
            limit = rounds * cfg['bursts']
            due = time.monotonic_ns()
            policy = None
            if cfg.get('adaptive_probes'):
                from pico_adaptive_probes import AdaptiveProbes
                policy = AdaptiveProbes(due, cfg['application_interval_ms'] * 1_000_000, interval)
            previous_send = due
            while not stopped.is_set() and (seq < limit or pending):
                now = time.monotonic_ns()
                if policy:
                    due = policy.due(seq, previous_send, now, cfg.get('app_epoch_ns'))
                if seq < limit and now >= due:
                    previous_send = now
                    if seq % rounds == 0:
                        current = ProbeGroup(clocks)
                        pending[seq//rounds] = current
                    before = clocks
                    for role, stamp in send_round(socks, token, seq, grouped).items():
                        current.sent[seq,role] = stamp, before[role]
                    seq += 1
                    due += interval
                    if due <= time.monotonic_ns():
                        due = time.monotonic_ns() + interval
                latest = clocks
                while pending:
                    index = next(iter(pending))
                    end = (index+1)*rounds
                    if seq < end:
                        break
                    group = pending[index]
                    if len(group.sent) != rounds*len(paths):
                        break
                    last_send = max(group.sent[end-1,r][0] for r in paths)
                    wait_limit = cfg.get('report_timeout_ms', 150) * 1_000_000
                    if not group.ready(latest) and time.monotonic_ns()-last_send < min(age_limit, wait_limit):
                        break
                    del pending[index]
                    report = group.report(latest, age_limit)
                    if policy:
                        policy.observe(time.monotonic_ns(), report['samples'])
                    output.put_nowait(report)
                timeout = min(.01, max(0, (due-time.monotonic_ns())/1e9)) if seq < limit else .005
                ready, _, _ = select.select(list(socks), [], [], timeout)
                for sock in ready:
                    try:
                        data = sock.recv(128)
                    except ConnectionRefusedError:
                        continue
                    seen = time.monotonic_ns()
                    if len(data) != BEACON.size:
                        continue
                    key, n, rx = BEACON.unpack(data)
                    role = socks[sock]
                    ident = n, role
                    group = pending.get(n//rounds)
                    if key == token and rx and group and ident in group.sent and ident not in group.replies:
                        group.replies[ident] = rx, seen
                        group.last_ingress[role] = max(group.last_ingress.get(role, 0), rx)
                        if on_reply:
                            tx,a = group.sent[ident]
                            if a and 0 <= tx-a['t4'] <= age_limit:
                                on_reply(role, n, tx, rx, seen, a)

    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(sample_clocks), pool.submit(pump)]
        try:
            for _ in range(cfg['bursts']):
                while True:
                    for job in jobs:
                        if job.done():
                            job.result()
                    try:
                        report = output.get(timeout=.05)
                        break
                    except queue.Empty:
                        continue
                yield report
        finally:
            stopped.set()
''',
'pico-beacon-stub/test_inversion.py': r'''import contextlib
import io
import json
import signal
import tempfile
import unittest
from unittest.mock import patch

from test_service import rows, vector, service
from inversion import invert, switch_result


class InversionTests(unittest.TestCase):
    def test_switch_requires_fresh_complete_post_change_evidence(self):
        data = rows(2, (65, 30, 50))
        event = dict(samples=data, burst=5, forecast=vector(data, seq=2),
                     published_start_ns=300000000, published_end_ns=300020000)
        marker = dict(start_ns=199000000, end_ns=200000000)
        result = switch_result(event, marker)
        self.assertEqual(result["hold_ms"], {"sink-1": 0, "sink-2": 35, "sink-3": 15})
        self.assertEqual((result["latency_low_ms"], result["latency_high_ms"]), (100, 101.02))
        self.assertIsNone(switch_result(event, dict(marker, end_ns=200000001)))
        event["published_end_ns"] = event["forecast"]["expires_router_ns"] + 1
        self.assertIsNone(switch_result(event, marker))

    def test_restores_original_delay_when_measurement_fails(self):
        active = [15]
        def emulate(*args):
            if args[:4] == ("ip", "-j", "-4", "addr"):
                return '[{"ifname":"eth1"}]'
            if args[:4] == ("ip", "-j", "-4", "route"):
                return '[{"dev":"eth1"}]'
            if args[0] == "tc":
                return f"qdisc netem 20: root refcnt 2 limit 1000 delay {active[0]}ms"
            self.assertEqual(args[:5], ("sudo", "-n", "tc", "qdisc", "change"))
            active[0] = int(args[-1][:-2])
        paths = {"sink-1":{"router":"10.237.1.1","sink":"10.237.1.2"}}
        with patch("inversion.command", side_effect=emulate), patch.object(
                signal, "SIGHUP", 1, create=True), patch("signal.signal"):
            with self.assertRaisesRegex(ValueError, "measurement failed"):
                with invert(paths):
                    self.assertEqual(active[0], 65)
                    raise ValueError("measurement failed")
            self.assertEqual(active[0], 15)

    def test_change_occurs_between_publications(self):
        active = []
        @contextlib.contextmanager
        def change(_):
            active.append(True)
            try:
                yield {"start_ns": 100, "end_ns": 101}
            finally:
                active.pop()
        def stream(cfg):
            for burst in range(4):
                self.assertEqual(bool(active), burst >= 2)
                v = vector(rows(1, (65,30,50) if active else (15,30,50)))
                v["expires_router_ns"] = 10**20
                yield dict(burst=burst, forecast=v)
        with tempfile.TemporaryDirectory() as folder, patch("inversion.invert",change), patch.object(
                service, "events",stream), contextlib.redirect_stdout(io.StringIO()) as output:
            service.main(dict(feed_dir=folder,session="example",inversion=True,paths={},bursts=4))
        log = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([bool(e["inversion"]) for e in log], [False,False,True,True])
        self.assertFalse(active)
''',
'pico-beacon-stub/inversion.py': r'''"""Change a single existing DISCO netem branch between two PICO bursts."""
import contextlib
import ipaddress
import json
import re
import signal
import subprocess
import time


def command(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=8).stdout.strip()


def netem(dev, expected_ms):
    state = command("tc", "qdisc", "show", "dev", dev)
    pattern = (r"qdisc netem (20:) root (?:refcnt \d+ )?limit (\d+) "
               r"delay ([\d.]+)(ms|us|s)")
    match = re.fullmatch(pattern, state)
    if not match:
        raise RuntimeError(f"{dev}: expected a single delay-only DISCO netem queue, found {state}")
    delay = float(match[3]) * {"ms": 1, "us": .001, "s": 1000}[match[4]]
    if abs(delay - expected_ms) > .001:
        raise RuntimeError(f"{dev}: expected {expected_ms} ms, found {state}")
    return state, match[2]


@contextlib.contextmanager
def invert(paths, *, wait_for_trigger=None):
    path = paths["sink-1"]
    entries = json.loads(command("ip", "-j", "-4", "addr", "show", "to",
                                 str(ipaddress.IPv4Address(path["router"])) + "/32"))
    if len(entries) != 1:
        raise RuntimeError("Cannot identify sink-1 egress interface")
    dev = entries[0]["ifname"]
    route = json.loads(command("ip", "-j", "-4", "route", "get", path["sink"],
                               "from", path["router"]))
    if len(route) != 1 or route[0]["dev"] != dev:
        raise RuntimeError("Sink-1 route does not use its dedicated experiment interface")
    old, limit = netem(dev, 15)
    def change(ms):
        command("sudo", "-n", "tc", "qdisc", "change", "dev", dev, "root", "handle",
                "20:", "netem", "limit", limit, "delay", f"{ms}ms")
    def interrupt(signum, frame):
        raise InterruptedError(f"router worker received signal {signum}")
    if wait_for_trigger is not None:
        wait_for_trigger()
    handlers = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGHUP)}
    try:
        start = time.monotonic_ns()
        change(65)
        end = time.monotonic_ns()
        new, _ = netem(dev, 65)
        yield dict(interface=dev, before=old, after=new, start_ns=start, end_ns=end)
    finally:
        try:
            change(15)
            restored, _ = netem(dev, 15)
            if restored != old:
                raise RuntimeError(f"Restored qdisc differs: {restored}")
        finally:
            for sig, handler in handlers.items():
                signal.signal(sig, handler)


def switch_result(event, marker):
    vector = event["forecast"]
    if not vector or vector["reference"] != "sink-1" or vector["hold_ns"] is None:
        return None
    holds = vector["hold_ns"]
    if set(holds) != {"sink-1", "sink-2", "sink-3"} or not (
            holds["sink-1"] == 0 and holds["sink-2"] > 0 and holds["sink-3"] > 0):
        return None
    rows = [r for r in event["samples"] if r["seq"] == vector["source_seq"] and
            r["status"] == "ok" and r["tx_router_ns"] >= marker["end_ns"]]
    if {r["sink"] for r in rows} != set(holds) or event["published_end_ns"] > vector["expires_router_ns"]:
        return None
    return dict(burst=event["burst"] + 1, source_seq=vector["source_seq"],
                hold_ms={s: ns / 1e6 for s, ns in holds.items()},
                latency_low_ms=(event["published_start_ns"] - marker["end_ns"]) / 1e6,
                latency_high_ms=(event["published_end_ns"] - marker["start_ns"]) / 1e6)
''',
'pico-beacon-stub/router.py': r'''"""PICO router smoke sender. All times on the wire use CLOCK_MONOTONIC."""
import json
import select
import socket
import struct
import sys
import time
from contextlib import ExitStack

BEACON = struct.Struct("!16sIQ")
CLOCK = struct.Struct("!16sIQQQ")
PORT = 49103
PICO_SLOT_BASE = 0x50490000


def beacon_sockets(stack, paths):
    socks = {}
    for role, path in paths.items():
        sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        if 'priority_slot' in path:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_PRIORITY, PICO_SLOT_BASE + path['priority_slot'])
        sock.bind((path['router'], 0))
        sock.connect((path['sink'], PORT))
        socks[sock] = role
    return socks


def send_round(socks, token, seq, grouped, request_bytes=28):
    beacon = BEACON.pack(token, seq, 0)[:request_bytes]
    sent = {}
    for sock, role in socks.items():
        stamp = time.monotonic_ns()
        sent[role] = stamp
        try:
            sock.send(beacon)
        except ConnectionRefusedError:
            continue
    # The qdisc cannot release any member before the last socket submits.
    # This is a common source submission timestamp, not a NIC TX timestamp.
    return dict.fromkeys(sent, stamp) if grouped else sent


def calibrate(token, peer, *, required=True):
    samples = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(tuple(peer))
        s.settimeout(.15)
        for n in range(16):
            t1 = time.monotonic_ns()
            try:
                s.send(BEACON.pack(token, n, t1))
                data = s.recv(128)
                t4 = time.monotonic_ns()
            except (socket.timeout, ConnectionRefusedError):
                continue
            if len(data) == CLOCK.size:
                key, seq, echoed, t2, t3 = CLOCK.unpack(data)
                if (key, seq, echoed) == (token, n, t1) and 0 <= t3-t2 <= t4-t1:
                    # Sink clock minus router clock, with arbitrary path asymmetry.
                    samples.append(dict(t1=t1, t2=t2, t3=t3, t4=t4, low=t3-t4, high=t2-t1))
    if len(samples) < 3:
        if not required:
            return None, samples
        raise RuntimeError(f"Insufficient clock replies from {peer}")
    return min(samples, key=lambda s: s["high"]-s["low"]), samples


def forward_bounds(tx, rx, reply, before, after):
    if max(before["low"], after["low"]) > min(before["high"], after["high"]):
        return None
    # Envelope accommodates drift between bracketing calibrations.
    low = max(0, rx-tx-max(before["high"], after["high"]))
    high = min(reply-tx, rx-tx-min(before["low"], after["low"]))
    return (low, high) if low <= high else None


def capture(paths, token, rounds, hz, *, first_seq=0, on_reply=None, request_bytes=28):
    interval = round(1e9/hz)
    before, after, clocks = {}, {}, {}
    for role, path in paths.items():
        before[role], samples = calibrate(token, path["control"], required=False)
        clocks[role] = {"before": samples}
    tx, arrivals = {}, {}
    with ExitStack() as stack:
        socks = beacon_sockets(stack, paths)
        grouped = all('priority_slot' in path for path in paths.values())
        next_tx = time.monotonic_ns()
        seq = first_seq
        stop_seq = first_seq + rounds
        while True:
            now = time.monotonic_ns()
            if seq < stop_seq and now >= next_tx:
                for role, stamp in send_round(socks, token, seq, grouped, request_bytes).items():
                    tx[role, seq] = stamp
                seq += 1
                next_tx = time.monotonic_ns() + interval
                deadline = next_tx + 1000000000
            if seq == stop_seq and (len(arrivals) == len(tx) or time.monotonic_ns() >= deadline):
                break
            timeout = max(0, (next_tx if seq < stop_seq else deadline)-time.monotonic_ns())/1e9
            ready, _, _ = select.select(list(socks), [], [], timeout)
            for sock in ready:
                try:
                    data = sock.recv(128)
                except ConnectionRefusedError:
                    continue
                seen = time.monotonic_ns()
                if len(data) != BEACON.size:
                    continue
                key, n, rx = BEACON.unpack(data)
                ident = (socks[sock], n)
                if key == token and rx and ident in tx and ident not in arrivals:
                    arrivals[ident] = (rx, seen)
                    if on_reply is not None:
                        role = socks[sock]
                        on_reply(role, n, tx[ident], rx, seen, before[role])
    for role, path in paths.items():
        after[role], clocks[role]["after"] = calibrate(token, path["control"], required=False)
    rows = []
    for (role, n), sent in tx.items():
        row = dict(sink=role, seq=n, tx_router_ns=sent, status="missing")
        if (role, n) in arrivals:
            rx, seen = arrivals[role, n]
            bounds = (forward_bounds(sent, rx, seen, before[role], after[role])
                      if before[role] and after[role] else None)
            row.update(ingress_sink_ns=rx, reply_router_ns=seen, status="clock-inconsistent")
            if bounds:
                low, high = bounds
                row.update(status="ok", forward_low_ms=low/1e6, forward_high_ms=high/1e6,
                           forward_mid_ms=(low+high)/2e6)
        rows.append(row)
    return dict(clock_samples=clocks, clock_before=before, clock_after=after, samples=rows)


if __name__ == "__main__":
    cfg = json.load(sys.stdin)
    print(json.dumps(capture(cfg["paths"], bytes.fromhex(cfg["session"]), cfg["rounds"], cfg["hz"])))
''',
'pico-beacon-stub/service.py': r'''"""Burst-calibrated PICO measurement and causal persistence forecasts."""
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
''',
'pico-beacon-stub/run_pico.py': r'''"""Run NTP-based PICO with managed XDP stubs on the allocated Emulab paths."""
import argparse
import contextlib
import ipaddress
import json
import os
from pathlib import Path
import secrets
import shlex
import statistics
import subprocess
import time

from run_stub import BASE, install_dependencies, running_stub, ssh

STANDALONE = BASE.parent / "pico-standalone"

# A private directory on the router keeps concurrent runs and imports isolated.
WORKER = """
import json, sys, tempfile
from pathlib import Path
cfg = json.load(sys.stdin)
with tempfile.TemporaryDirectory(prefix="pico-") as folder:
    for name, code in cfg.pop("modules").items():
        Path(folder, name).write_text(code)
    sys.path.insert(0, folder)
    from service import main
    main(cfg)
"""

def load_inventory(filename):
    data = json.loads(filename.read_text())
    nodes, paths = data["nodes"], data["paths"]
    if not paths or "router-2" in paths:
        raise ValueError("Provide at least one sink and a separate router-2")
    endpoints = set()
    for role in ["router-2", *paths]:
        host, port = nodes[role]
        if not host or not 1 <= int(port) <= 65535 or (host, port) in endpoints:
            raise ValueError(f"Invalid or duplicate SSH endpoint for {role}")
        endpoints.add((host, port))
    pairs = [(str(ipaddress.IPv4Address(p["router_ip"])), str(ipaddress.IPv4Address(p["sink_ip"])))
             for p in paths.values()]
    if any(a == b for a, b in pairs) or len({b for a, b in pairs}) != len(pairs):
        raise ValueError("Router and sink addresses must identify distinct endpoints")
    return data


def preflight(nodes, user, role, addresses, host_aliases=()):
    command = 'set -eu\nhostname -f\nip -j -4 addr show up\nntpq -pn'
    result = subprocess.run(ssh(nodes, user, role, command), capture_output=True, text=True, timeout=20)
    if result.returncode:
        raise RuntimeError(f"{role}: NTP/SSH preflight failed: {result.stderr.strip()}")
    name, addr_json, peers = result.stdout.strip().split("\n", 2)
    local = {a["local"] for row in json.loads(addr_json) for a in row["addr_info"]}
    host, port = nodes[role]
    fqdn = name.strip().lower().rstrip(".")
    allowed = {alias.lower().rstrip(".") for alias in host_aliases}
    if int(port) == 22:
        allowed.add(host.lower().rstrip("."))
    if fqdn.split(".")[0] != role.lower() and fqdn not in allowed:
        raise RuntimeError(f"{role}: SSH to {host}:{port} returned hostname {name}; "
                           f"expected role {role} or an inventory hostname in {sorted(allowed)}")
    missing = set(addresses) - local
    if missing:
        raise RuntimeError(f"{role}: {name} is missing experiment IPs {sorted(missing)}; "
                           f"active IPv4 addresses: {sorted(local)}")
    if not any(line.startswith("*") for line in peers.splitlines()):
        raise RuntimeError(f"{role}: ntpd has no selected peer\n{peers}")
    return dict(host=name, addresses=addresses, ntpq=peers)


def run(args):
    inventory = load_inventory(args.inventory)
    nodes, branches = inventory["nodes"], inventory["paths"]
    if args.inversion and (set(branches) != {"sink-1","sink-2","sink-3"} or args.bursts < 2):
        raise ValueError("Inversion requires all three sinks and at least two bursts")
    user = args.user or inventory["user"]
    session = secrets.token_hex(16)
    out = args.output or Path("results") / (time.strftime("pico-%Y%m%d-%H%M%S-") + session[:8])
    out.mkdir(parents=True, exist_ok=False)
    print("Results:", out.resolve(), flush=True)
    meta = dict(session=session, status="starting", inventory=inventory, ntp={}, mode=args.mode,
                rounds=args.rounds, bursts=args.bursts, hz=args.hz, max_age_ms=args.max_age_ms,
                inversion_requested=args.inversion)
    def save():
        tmp = out / "run.tmp"
        tmp.write_text(json.dumps(meta, indent=2))
        tmp.replace(out / "run.json")

    save()
    try:
        for role in ["router-2", *branches]:
            addresses = ([p["router_ip"] for p in branches.values()] if role == "router-2"
                         else [branches[role]["sink_ip"]])
            aliases = inventory.get("host_aliases", {}).get(role, [])
            meta["ntp"][role] = preflight(nodes, user, role, addresses, aliases)
        files = [BASE/"router.py", BASE/"service.py", STANDALONE/"pico.py", STANDALONE/"disco_holds.py"]
        if args.inversion:
            files.append(BASE/"inversion.py")
        cfg = dict(inversion=args.inversion, session=session, rounds=args.rounds, bursts=args.bursts, hz=args.hz,
                   max_age_ms=args.max_age_ms, feed_dir=args.feed_dir,
                   paths={}, modules={p.name:p.read_text() for p in files})
        code = (BASE/"beacon.h").read_text() + "\n" + (BASE/"ingress.c").read_text()
        launcher = ("set -- $SSH_CONNECTION; exec sudo -n /usr/bin/python3 -u -c "
                    + shlex.quote((BASE/"stub.py").read_text()) + ' "$3" ' + shlex.quote(code))
        with contextlib.ExitStack() as stack:
            for role, path in branches.items():
                if args.install:
                    install_dependencies(nodes, user, role, out)
                settings = dict(session=session, mode=args.mode, router=path["router_ip"], sink=path["sink_ip"])
                ready = stack.enter_context(running_stub(ssh(nodes, user, role, launcher), settings,
                                                         out/(role+".log")))
                cfg["paths"][role] = dict(router=settings["router"], sink=settings["sink"], **ready)
                print(f"{role}: XDP ready on {ready['interface']}", flush=True)
            meta.update(status="measuring", paths=cfg["paths"],
                        router_feed=args.feed_dir.rstrip("/")+"/"+session+"/latest.json")
            print("Live feed on router-2:", meta["router_feed"], flush=True)
            save()
            # Bound the remote process too, including unsuccessful management clock probes.
            seconds = int(30 + args.bursts*(args.rounds/args.hz + 8*len(branches) + 5))
            cmd = f"exec timeout {seconds} python3 -u -c " + shlex.quote(WORKER)
            err = stack.enter_context((out/"router.log").open("w"))
            obs = stack.enter_context((out/"observations.jsonl").open("w"))
            vectors = stack.enter_context((out/"delays.jsonl").open("w"))
            proc = stack.enter_context(subprocess.Popen(ssh(nodes, user, "router-2", cmd),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, text=True))
            try:
                proc.stdin.write(json.dumps(cfg))
                proc.stdin.close()
                counts = {role:0 for role in branches}
                published = scored = received = 0
                for line in proc.stdout:
                    event = json.loads(line)
                    if event["session"] != session or event["burst"] != received:
                        raise RuntimeError("Unexpected router event identity")
                    obs.write(line)
                    obs.flush()
                    received += 1
                    marker = event.get("inversion")
                    if marker and "switch" not in meta:
                        from inversion import switch_result
                        result = switch_result(event, marker)
                        if result:
                            meta.update(switch=result, delay_change=marker)
                            save()
                            print("First new reference and holds:", json.dumps(result), flush=True)
                    for row in event["samples"]:
                        counts[row["sink"]] += int(row["status"] == "ok")
                    scored += event["score"]["scored"]
                    vector = event["forecast"]
                    if vector:
                        published += 1
                        vectors.write(json.dumps(vector) + "\n")
                        vectors.flush()
                    print(f"Burst {received}: reference={vector['reference'] if vector else None}, "
                          f"prior forecast MAE (ms)={event['score']['mae_ms']}",
                          flush=True)
                    for role in branches:
                        valid = [r for r in event["samples"] if r["sink"] == role and r["status"] == "ok"]
                        if valid:
                            median = statistics.median(r["forward_mid_ms"] for r in valid)
                            width = max(r["forward_high_ms"]-r["forward_low_ms"] for r in valid)
                            print(f"  {role}: {len(valid)}/{args.rounds} usable, median {median:.3f} ms, "
                                  f"max interval width {width:.3f} ms", flush=True)
                        else:
                            print(f"  {role}: 0/{args.rounds} usable", flush=True)
                if proc.wait() or received != args.bursts:
                    raise RuntimeError(f"Router ended early. Inspect {out/'router.log'}")
            finally:
                if proc.poll() is None:
                    proc.terminate()
        total = args.rounds * args.bursts
        meta.update(usable=counts, attempted_per_sink=total, published=published, scored=scored)
        expected_scores = (args.bursts-1) * args.rounds * len(branches)
        meta["eligible_after_warmup"] = expected_scores
        meta["status"] = ("complete" if published == received and all(n == total for n in counts.values())
                          else "partial")
        if args.inversion:
            meta["restoration_verified"] = True  # Worker exits successfully only after readback.
            if "switch" not in meta:
                meta["status"] = "no-switch"
        print(meta["status"], counts, "usable out of", total, "per sink")
        return 0 if meta["status"] == "complete" else 2
    except BaseException as exc:
        meta.update(status="interrupted" if isinstance(exc, KeyboardInterrupt) else "failed", error=str(exc))
        raise
    finally:
        save()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, default=STANDALONE/"emulab.json")
    parser.add_argument("--user", default=os.getenv("PICO_USER"))
    parser.add_argument("--mode", choices=["generic", "native"], default="generic")
    parser.add_argument("--inversion", action="store_true", help="Raise sink-1 from 15 to 65 ms halfway through, then restore it")
    parser.add_argument("--install", action="store_true", help="install sink BCC/libbpf dependencies")
    parser.add_argument("--bursts", type=int, default=10)
    parser.add_argument("--rounds", type=int, default=100)
    parser.add_argument("--hz", type=int, default=100)
    parser.add_argument("--max-age-ms", type=int, default=1000)
    parser.add_argument("--feed-dir", default="~/pico-runs", help="parent directory on router-2 for live feeds")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not (1 <= args.rounds <= 10000 and 1 <= args.hz <= 1000
            and 1 <= args.bursts <= 10000 and args.max_age_ms > 0):
        parser.error("Use 1..10000 rounds/bursts, 1..1000 Hz, and positive max age")
    raise SystemExit(run(args))
''',
'pico-beacon-stub/run_stub.py': r'''"""Start two temporary sink stubs over SSH and run a PICO beacon smoke test."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import select
import shlex
import statistics
import subprocess
import time
import xml.etree.ElementTree as ET

BASE = Path(__file__).resolve().parent
ROLES = ("router-2", "sink-1", "sink-2")


def inventory(path):
    result = {}
    for node in ET.parse(path).getroot().findall("{*}node"):
        role = node.get("client_id")
        if role not in ROLES:
            continue
        entries = {(l.get("hostname"), int(l.get("port", "22")))
                   for l in node.findall("{*}services/{*}login") if l.get("hostname")}
        if role in result or len(entries) != 1:
            raise ValueError(f"Ambiguous SSH information for {role}")
        result[role] = entries.pop()
    if set(result) != set(ROLES) or len(set(result.values())) != 3:
        raise ValueError("Use the allocation manifest with SSH logins for router-2, sink-1 and sink-2")
    return result


def ssh(nodes, user, role, command):
    host, port = nodes[role]
    args = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
            "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2", "-p", str(port)]
    key = os.environ.get("PICO_SSH_KEY") or os.environ.get("DISCO_SSH_KEY")
    if key:
        args.extend(["-i", key, "-o", "IdentitiesOnly=yes"])
    return args + [f"{user}@{host}", command]


INSTALL = """set -eu
kernel=$(uname -r)
headers=/lib/modules/$kernel/build/Makefile
check_bcc() { /usr/bin/python3 -c 'from bcc import BPF'; }
check_libbpf() { /usr/bin/python3 -c 'import ctypes, ctypes.util; ctypes.CDLL(ctypes.util.find_library("bpf") or "libbpf.so.0").bpf_link_create'; }
echo "Checking XDP dependencies on $(hostname) for kernel $kernel"
set --
if ! check_bcc; then set -- "$@" python3-bpfcc; fi
if ! check_libbpf; then set -- "$@" libbpf0; fi
if [ ! -f "$headers" ]; then set -- "$@" "linux-headers-$kernel"; fi
if [ "$#" -eq 0 ]; then echo "Dependencies already available"; exit 0; fi

fetch() {
    fetch_limit=$1
    shift
    sudo -n timeout "$fetch_limit" apt-get -o Acquire::Retries=0 -o Acquire::http::Timeout=20 -o Acquire::https::Timeout=20 -o DPkg::Lock::Timeout=30 "$@"
}
echo "Fetching $* using existing package lists"
if ! fetch 180 -y --download-only install "$@"; then
    echo "Initial download failed. Refreshing package lists once."
    fetch 90 update
    echo "Retrying download of $*"
    fetch 180 -y --download-only install "$@"
fi
echo "Installing downloaded packages: $*"
sudo -n env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=30 -y --no-download install "$@"
check_bcc
check_libbpf
test -f "$headers"
echo "XDP dependencies ready"
"""


def install_dependencies(nodes, user, role, out):
    host = nodes[role][0]
    path = out / (role + "-install.log")
    print(f"{role} ({host}): checking dependencies. Log: {path}", flush=True)
    with path.open("w") as log:
        try:
            subprocess.run(ssh(nodes, user, role, INSTALL), stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=900)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            log.flush()
            tail = "\n".join(path.read_text(errors="replace").splitlines()[-15:])
            raise RuntimeError(f"{role} ({host}): dependency setup failed. See {path}\n{tail}") from exc


@contextlib.contextmanager
def running_stub(cmd, cfg, log):
    with log.open("w") as errors, subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                    stderr=errors, text=True) as p:
        try:
            p.stdin.write(json.dumps(cfg)+"\n")
            p.stdin.flush()
            if not select.select([p.stdout], [], [], 75)[0]:
                raise RuntimeError(f"Stub startup timed out. See {log}")
            line = p.stdout.readline()
            if not line:
                raise RuntimeError(f"Stub could not attach. See {log}")
            ready = json.loads(line)
            if not ready.get("ready"):
                raise RuntimeError(f"Unexpected startup reply: {ready}")
            yield ready
        finally:
            p.stdin.close()
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


def run(args):
    nodes = inventory(args.manifest)
    token = secrets.token_hex(16)
    out = args.output or Path("results") / (time.strftime("beacons-%Y%m%d-%H%M%S-") + token[:6])
    out.mkdir(parents=True, exist_ok=False)
    print("Results:", out.resolve(), flush=True)
    code = (BASE/"stub.py").read_text()
    source = (BASE/"beacon.h").read_text() + "\n" + (BASE/"ingress.c").read_text()
    launcher = "set -- $SSH_CONNECTION; exec sudo -n /usr/bin/python3 -u -c " + shlex.quote(code) + ' "$3" ' + shlex.quote(source)
    paths = {}
    with contextlib.ExitStack() as stack:
        for b in (1, 2):
            role = f"sink-{b}"
            if args.install:
                install_dependencies(nodes, args.user, role, out)
            cfg = dict(session=token, mode=args.mode, router=f"10.237.{b}.1", sink=f"10.237.{b}.2")
            ready = stack.enter_context(running_stub(ssh(nodes, args.user, role, launcher), cfg, out/(role+".log")))
            paths[role] = dict(router=cfg["router"], sink=cfg["sink"], **ready)
            print(f"{role}: {ready['mode']} XDP ready on {ready['interface']}", flush=True)
        router = "/usr/bin/python3 -u -c " + shlex.quote((BASE/"router.py").read_text())
        cfg = dict(session=token, paths=paths, rounds=args.rounds, hz=args.hz)
        result = subprocess.run(ssh(nodes, args.user, "router-2", router), input=json.dumps(cfg),
                                capture_output=True, text=True, timeout=45+args.rounds/args.hz*2)
        (out/"router.log").write_text(result.stderr)
        if result.returncode:
            raise RuntimeError(f"Router failed. See {out/'router.log'}")
        report = json.loads(result.stdout)
    report.update(mode=args.mode, paths=paths, hz=args.hz, rounds=args.rounds)
    (out/"beacons.json").write_text(json.dumps(report, indent=2)+"\n")
    ok = True
    for name in paths:
        rows = [r for r in report["samples"] if r["sink"] == name]
        good = [r for r in rows if r["status"] == "ok"]
        print(f"{name}: {len(good)}/{len(rows)} usable one-way samples", end="")
        if good:
            med = statistics.median(r["forward_mid_ms"] for r in good)
            width = max(r["forward_high_ms"]-r["forward_low_ms"] for r in good)
            print(f", median {med:.3f} ms, max interval width {width:.3f} ms", end="")
        print()
        ok &= len(good) == len(rows)
    if not ok:
        raise SystemExit("Incomplete measurements. Inspect beacons.json before using the values.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--manifest", type=Path, required=True)
    p.add_argument("--user", required=True)
    p.add_argument("--install", action="store_true", help="install Ubuntu 22.04 sink dependencies")
    p.add_argument("--mode", choices=("native", "generic"), default="generic")
    p.add_argument("--rounds", type=int, default=200)
    p.add_argument("--hz", type=int, default=100)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    if not 1 <= args.rounds <= 10000 or not 1 <= args.hz <= 1000:
        p.error("Use 1..10000 rounds and 1..1000 Hz")
    run(args)
''',
'pico-beacon-stub/audit_claims.py': r'''"""Compare optional application delay claims with the operator's XDP measurements."""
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
''',
'pico-beacon-stub/verify_netns.py': r'''"""Exercise the real three-sink XDP service on private Linux veths and queues."""
import argparse
import contextlib
import json
from pathlib import Path
import secrets
import statistics
import subprocess
import sys

from run_stub import BASE, running_stub

sys.path.insert(0, str(BASE.parent/"pico-standalone"))
from service import events

# Only the test driver knows these impairments. The service sees timestamps.
PHASES = (
    ("normal", [15, 30, 50], 0, None, "sink-3"),
    ("inverted", [50, 30, 15], 0, None, "sink-1"),
    ("step", [15, 65, 50], 0, None, "sink-2"),
    ("return-delay", [15, 65, 50], 30, None, "sink-2"),
    ("loss", [15, 65, 50], 0, 2, None),
    ("recovery", [15, 65, 50], 0, None, "sink-2"),
)


def command(*argv):
    subprocess.run(argv, check=True)


def evaluate_phases(cfg, result):
    stream = events(cfg)
    step_rtt = {}
    with result.open("w") as log:
        for name, forward, reverse, drop, expected in PHASES:
            for i, delay in enumerate(forward, 1):
                args = ["tc", "qdisc", "replace", "dev", f"d{i}", "root", "netem", "delay", f"{delay}ms"]
                if drop == i:
                    args += ["loss", "100%"]
                command(*args)
            # XDP_TX can bypass the sink's qdisc. Shape on an independent bridge.
            for i in range(1, 4):
                command("ip", "netns", "exec", cfg["bridge_ns"], "tc", "qdisc", "replace", "dev", f"up{i}",
                        "root", "netem", "delay", f"{reverse}ms")
            e = next(stream)
            log.write(json.dumps(dict(phase=name, **e))+"\n")
            log.flush()
            for i, delay in enumerate(forward, 1):
                rows = [r for r in e["samples"] if r["sink"] == f"sink-{i}"]
                if drop == i:
                    if any(r["status"] != "missing" for r in rows):
                        raise RuntimeError(f"{name}: expected loss on sink-{i}")
                else:
                    if any(r["status"] != "ok" for r in rows):
                        raise RuntimeError(f"{name}: incomplete measurements on sink-{i}")
                    mid = statistics.median(r["forward_mid_ms"] for r in rows)
                    if abs(mid - delay) > 5:
                        raise RuntimeError(f"{name}: sink-{i} median {mid:.2f}, expected {delay} +/-5 ms")
                    rtt = statistics.median((r["reply_router_ns"]-r["tx_router_ns"])/1e6 for r in rows)
                    if name == "step":
                        step_rtt[i] = rtt
                    if name == "return-delay" and abs(rtt-step_rtt[i]-30) > 5:
                        raise RuntimeError(f"{name}: injected return delay missing on sink-{i}")
            v = e["forecast"]
            if expected is None and v is not None:
                raise RuntimeError("Published despite a missing sink")
            if expected and (not v or v["reference"] != expected):
                raise RuntimeError(f"{name}: expected reference {expected}")
            print(f"PASS {name}", flush=True)


def main():
    token = secrets.token_hex(16)
    result = Path("results")/("pico-netns-"+token[:12]+".jsonl")
    result.parent.mkdir(exist_ok=True)
    router = "pr-"+token[:10]
    bridge = "pb-"+token[:10]
    sinks = ["ps%d-%s" % (i,token[:10]) for i in range(1,4)]
    cfg = dict(session=token, rounds=20, bursts=len(PHASES), hz=100, max_age_ms=2000,
               paths={}, bridge_ns=bridge)
    with contextlib.ExitStack() as stack:
        for ns in [router, bridge, *sinks]:
            command("ip","netns","add",ns)
            stack.callback(command,"ip","netns","del",ns)
            command("ip","-n",ns,"link","set","lo","up")
        for i, ns in enumerate(sinks, 1):
            for kind, prefix in [("data","198.18"),("clock","198.19")]:
                dev = kind[0]+str(i)
                if kind == "data":
                    command("ip","-n",bridge,"link","add",f"br{i}","type","bridge")
                    command("ip","-n",bridge,"link","set",f"br{i}","up")
                    for owner,nic,port in [(router,dev,f"up{i}"),(ns,kind,f"down{i}")]:
                        command("ip","link","add","name",nic,"netns",owner,"type","veth","peer",
                                "name",port,"netns",bridge)
                        command("ip","-n",bridge,"link","set",port,"master",f"br{i}")
                        command("ip","-n",bridge,"link","set",port,"up")
                else:
                    command("ip","link","add","name",dev,"netns",router,"type","veth","peer",
                            "name",kind,"netns",ns)
                for owner, nic, last in ((router,dev,1),(ns,kind,2)):
                    command("ip","-n",owner,"addr","add",f"{prefix}.{i}.{last}/30","dev",nic)
                    command("ip","-n",owner,"link","set",nic,"up")
            settings = dict(session=token, mode="generic", router=f"198.18.{i}.1",
                            sink=f"198.18.{i}.2", management=f"198.19.{i}.2")
            # Resolve ARP before the scored trials.
            command("ip","netns","exec",router,"ping","-q","-c","1",settings["sink"])
            cmd = ["ip","netns","exec",ns,sys.executable,"-u",str(BASE/"stub.py")]
            ready = stack.enter_context(running_stub(cmd,settings,result.with_suffix(f".sink{i}.log")))
            cfg["paths"][f"sink-{i}"] = dict(router=settings["router"],sink=settings["sink"],**ready)
        cmd = ["ip","netns","exec",router,sys.executable,str(Path(__file__).resolve()),"--worker",str(result.resolve())]
        subprocess.run(cmd, input=json.dumps(cfg), text=True, check=True, timeout=180)
    print("Results:", result.resolve())


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--worker", type=Path)
    args = ap.parse_args()
    if args.worker:
        evaluate_phases(json.load(sys.stdin), args.worker)
    else:
        main()
''',
'pico-beacon-stub/test_service.py': r'''"""Tests for the three-sink XDP service, forecast lifecycle, and claim audit."""
import contextlib
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from run_pico import BASE, STANDALONE, WORKER, load_inventory, preflight, ssh
sys.path.insert(0, str(STANDALONE))
import service
from audit_claims import audit, classify
from router import BEACON, CLOCK, PORT, calibrate

ROLES = ("sink-1", "sink-2", "sink-3")


def rows(seq, mids=(15,30,50), spread=0.2):
    return [dict(sink=s, seq=seq, status="ok", forward_low_ms=m-spread, forward_mid_ms=m,
                 forward_high_ms=m+spread, tx_router_ns=seq*100_000_000,
                 reply_router_ns=seq*100_000_000+int((m+1)*1e6)) for s,m in zip(ROLES,mids)]


def vector(data, seq=1):
    return service.forecast(data, ROLES, seq, (seq+1)*100_000_000, "session", 4, 500_000_000)


class ServiceTests(unittest.TestCase):
    def test_inventory_and_port(self):
        inv = load_inventory(STANDALONE/"emulab.json")
        self.assertEqual(set(inv["paths"]), set(ROLES))
        cmd = ssh(inv["nodes"], "bmkiitm", "router-2", "hostname")
        self.assertEqual(cmd[cmd.index("-p")+1], "28642")
        self.assertIn("bmkiitm@pc554.emulab.net", cmd)

    def test_preflight_wrong_host_address_ntp(self):
        addr = '[{"addr_info":[{"local":"10.2.1.1"}]}]'
        with patch("run_pico.subprocess.run") as run:
            run.return_value.returncode = 0
            for name, ip, peer, ok in [
                ("router-2", "10.2.1.1", "*peer", True),
                ("pc554", "10.2.1.1", "*peer", False),
                ("router-2", "10.2.1.2", "*peer", False),
                ("router-2", "10.2.1.1", " peer", False)]:
                run.return_value.stdout = f"{name}.experiment\n{addr}\n{peer}"
                args = ({"router-2":("host",28642)}, "user", "router-2", [ip])
                if ok:
                    self.assertEqual(preflight(*args)["ntpq"], peer)
                else:
                    with self.assertRaises(RuntimeError):
                        preflight(*args)

    def test_emulab_vm_and_sink_hostnames(self):
        inv = load_inventory(STANDALONE / "emulab.json")
        router_ips = [path["router_ip"] for path in inv["paths"].values()]
        cases = [
            ("router-2", "pcvm554-1.emulab.net", router_ips, router_ips, None),
            ("router-2", "router-2.slice.emulab.net", router_ips, router_ips, None),
            ("router-2", "pc554.emulab.net", router_ips, router_ips, "returned hostname"),
            ("router-2", "pcvm554-2.emulab.net", router_ips, router_ips, "returned hostname"),
            ("router-2", "pcvm554-1.emulab.net", router_ips, router_ips[:-1], "10.237.3.1"),
            ("sink-1", "pc506.emulab.net", ["10.237.1.2"], ["10.237.1.2"], None),
            ("sink-1", "pc434.emulab.net", ["10.237.1.2"], ["10.237.1.2"], "returned hostname"),
        ]
        for role, host, expected, present, error in cases:
            with self.subTest(role=role, host=host, present=present):
                addr = json.dumps([{"addr_info": [{"local": ip} for ip in present]}])
                reply = subprocess.CompletedProcess([], 0, f"{host}\n{addr}\n*peer", "")
                with patch("run_pico.subprocess.run", return_value=reply):
                    args = (inv["nodes"], inv["user"], role, expected, inv["host_aliases"].get(role, []))
                    if error:
                        with self.assertRaisesRegex(RuntimeError, error):
                            preflight(*args)
                    else:
                        self.assertEqual(preflight(*args)["host"], host)

    def test_normal_inverse_and_overlap(self):
        normal = vector(rows(1))
        self.assertEqual(normal["reference"], "sink-3")
        self.assertEqual(list(normal["hold_ns"].values()), [35_000_000,20_000_000,0])
        reverse = vector(rows(1,(50,30,15)))
        self.assertEqual(reverse["reference"], "sink-1")
        tie = vector(rows(1,(15,50,50)))
        self.assertIsNone(tie["reference"])
        self.assertIsNone(tie["hold_ns"])
        self.assertIsNone(tie["pairs"][-1]["faster"])

    def test_missing_stale_future_and_bad_clock(self):
        data = rows(1)
        self.assertIsNone(vector(data[:-1]))
        self.assertIsNone(vector(data, seq=2))
        data[0]["status"] = "clock-inconsistent"
        self.assertIsNone(vector(data))
        data[0]["status"] = "ok"
        data[1]["reply_router_ns"] = 900_000_000
        self.assertIsNone(vector(data))
        self.assertIsNone(service.forecast(rows(1),ROLES,1,900_000_000,"x",1,5))

    def test_future_measurement_does_not_change_prior_forecast(self):
        v = vector(rows(1))
        self.assertEqual(service.evaluate(rows(1), v)["scored"], 0)
        changed = rows(3,(50,30,15))
        summary = service.evaluate(changed, v)
        self.assertEqual(summary["scored"], 3)
        self.assertAlmostEqual(summary["mae_ms"],70/3)
        self.assertEqual(v["reference"], "sink-3")
        self.assertEqual(service.evaluate(rows(8),v)["scored"],0)

    def test_frozen_baseline_is_scored_on_same_eligible_observations(self):
        initial = vector(rows(1))
        changed = vector(rows(2,(50,30,15)),seq=2)
        data = rows(4,(50,30,15))
        data[-1]["status"] = "missing"
        result = service.evaluate(data,changed,initial["delay_ns"])
        self.assertEqual(result,dict(scored=2,total=3,mae_ms=0,frozen_mae_ms=17.5))

    def test_calibration_loss_and_mismatched_sequence_are_unusable(self):
        token = bytes(range(16))
        with patch("router.socket.socket") as factory:
            sock = factory.return_value.__enter__.return_value
            sock.recv.side_effect = socket.timeout()
            self.assertEqual(calibrate(token,("127.0.0.1",1),required=False),(None,[]))
            sock.recv.side_effect = None
            sock.recv.return_value = CLOCK.pack(token,333,4,5,6)
            with self.assertRaisesRegex(RuntimeError,"Insufficient"):
                calibrate(token,("127.0.0.1",1))

    def test_indexed_app_claims(self):
        data = rows(1)
        evidence = {("session",r["sink"],1):r for r in data}
        seen = set()
        def claim(sink, ms, **kw):
            return dict({"sink":sink,"seq":1,"session":"session","claimed_forward_ns":int(ms*1e6)}, **kw)
        for idx, ms in enumerate((50,30,15)):
            verdict = classify(claim(ROLES[idx],ms),evidence,seen)
            self.assertEqual(verdict,"consistent" if idx==1 else "inconsistent")
        self.assertEqual(classify(claim("sink-1",15),evidence,seen),"duplicate")
        self.assertEqual(classify(claim("sink-2",30,session="old"),evidence,seen),"unverifiable")
        self.assertEqual(classify(claim("sink-3",50,seq=9),evidence,seen),"unverifiable")
        self.assertEqual(classify({},evidence,seen),"invalid")
        data[0]["status"]="missing"
        self.assertEqual(classify(claim("sink-1",15),evidence,set()),"unverifiable")

    def test_audit_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            obs = folder/"observations.jsonl"
            obs.write_text(json.dumps(dict(session="s",samples=rows(1))))
            claims=folder/"claims.jsonl"
            claims.write_text(json.dumps(dict(session="s",sink="sink-1",seq=1,claimed_forward_ns=0))+"\n{")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(dict(audit(folder,claims)),{"inconsistent":1,"invalid":1})

    def test_atomic_feed_revoked_on_loss_and_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg=dict(feed_dir=tmp,session="test")
            filename=Path(tmp)/"test"/"latest.json"
            def state():
                return json.loads(filename.read_text())["status"]
            def stream(_):
                self.assertEqual(state(),"warming")
                yield {"forecast":vector(rows(1))}
                self.assertEqual(state(),"ready")
                yield {"forecast":None}
                self.assertEqual(state(),"unavailable")
                raise RuntimeError("transport failed")
            with patch.object(service,"events",stream), contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError,"transport failed"):
                    service.main(cfg)
            self.assertEqual(state(),"stopped")


class DatagramIntegration(unittest.TestCase):
    def test_three_sinks_two_bursts_over_udp(self):
        token = bytes(range(16))
        stopped = threading.Event()
        paths = {}
        def serve(sock, calibration):
            sock.settimeout(.05)
            while not stopped.is_set():
                try:
                    data, peer = sock.recvfrom(128)
                except socket.timeout:
                    continue
                key, seq, sent = BEACON.unpack(data)
                rx = time.monotonic_ns()
                packet = (CLOCK.pack(key,seq,sent,rx,time.monotonic_ns()) if calibration
                          else BEACON.pack(key,seq,rx))
                sock.sendto(packet,peer)
        with contextlib.ExitStack() as stack:
            threads=[]
            try:
                for i, role in enumerate(ROLES,2):
                    ip=f"127.0.0.{i}"
                    for port in [PORT,0]:
                        sock=stack.enter_context(socket.socket(socket.AF_INET,socket.SOCK_DGRAM))
                        sock.bind((ip,port))
                        thread=threading.Thread(target=serve,args=(sock,port==0))
                        thread.start()
                        threads.append(thread)
                    paths[role]=dict(router="127.0.0.1",sink=ip,control=sock.getsockname())
                cfg=dict(paths=paths, session=token.hex(), rounds=5,hz=100,bursts=2,max_age_ms=2000)
                module_files = (BASE/"router.py",BASE/"service.py",STANDALONE/"pico.py",
                                STANDALONE/"disco_holds.py")
                cfg["modules"] = {p.name:p.read_text() for p in module_files}
                with tempfile.TemporaryDirectory() as tmp:
                    cfg["feed_dir"] = tmp
                    result = subprocess.run([sys.executable,"-u","-c",WORKER],
                        input=json.dumps(cfg),capture_output=True,text=True,timeout=30,check=True)
                    output = [json.loads(line) for line in result.stdout.splitlines()]
                    feed = json.loads((Path(tmp)/cfg["session"]/"latest.json").read_text())
                    self.assertEqual(feed["status"],"stopped")
                self.assertEqual([e["score"]["scored"] for e in output],[0,15])
                self.assertEqual([e["forecast"]["version"] for e in output],[1,2])
                for i,e in enumerate(output):
                    self.assertEqual(set(e["clock_before"]),set(ROLES))
                    self.assertEqual(set(e["clock_after"]),set(ROLES))
                    self.assertEqual({r["seq"] for r in e["samples"]},set(range(i*5,i*5+5)))
                    self.assertTrue(all(r["status"]=="ok" for r in e["samples"]))
            finally:
                stopped.set()
                for t in threads:
                    t.join()


if __name__ == "__main__":
    unittest.main()
''',
'pico-beacon-stub/test_stub.py': r'''"""Exercise the packet handler itself, plus clock signs, asymmetry and a real UDP exchange."""
import ctypes
import os
import shlex
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from router import BEACON, CLOCK, PORT, capture, forward_bounds
from stub import configuration

BASE = Path(__file__).resolve().parent
TOKEN = bytes(range(16))
ROUTER = "10.237.1.1"
SINK = "10.237.1.2"


def checksum(data):
    total = sum(struct.unpack("!"+"H"*(len(data)//2), data))
    while total >> 16:
        total = (total & 65535) + (total >> 16)
    return (~total) & 65535


def frame(tags=(), token=TOKEN, dst=SINK, port=PORT, fragment=0):
    addresses = socket.inet_aton(ROUTER)+socket.inet_aton(dst)
    ip = struct.pack("!BBHHHBBH", 0x45, 0, 56, 100, fragment, 64, 17, 0)+addresses
    ip = ip[:10]+struct.pack("!H", checksum(ip))+ip[12:]
    ethernet = bytes.fromhex("020000000002020000000001")
    for proto in tags:
        ethernet += struct.pack("!HH", proto, 11)
    udp = struct.pack("!HHHH", 33222, port, 36, 0) + BEACON.pack(token, 33, 0)
    return ethernet+b"\x08\x00"+ip+udp


class PacketTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = Path(cls.tmp.name)
        c = d/"packet.c"
        lib = d/("packet.dll" if os.name == "nt" else "packet.so")
        c.write_text("#ifdef _MSC_VER\n#define __attribute__(x)\n#endif\n" + configuration(ROUTER, SINK, TOKEN)+(BASE/"beacon.h").read_text()+"""
#ifdef _WIN32
__declspec(dllexport)
#endif
int handle(byte *p, int len, nsec t) { return beacon_reply(p,p+len,t); }
#ifdef _WIN32
__declspec(dllexport)
#endif
int compact(byte *p, int len, nsec t) {
    int off = beacon_ip_offset(p,p+len,20);
    return off && expand_beacon(p,p+len+8,off) && beacon_reply(p,p+len+8,t);
}
""")
        # CC may include a driver subcommand, e.g. "zig cc".
        cc = shlex.split(os.environ.get("CC", "cc"))
        if os.name == "nt" and os.environ.get("PICO_MSVC"):
            subprocess.run([os.environ["PICO_MSVC"], "/nologo", "/LD", "/O2", "/std:c11", "/GS-",
                            str(c), "/link", "/noentry", "/nodefaultlib", "/out:"+str(lib)], cwd=d, check=True)
        else:
            subprocess.run([*cc, "-shared", "-O2", "-fPIC", str(c), "-o", str(lib)], check=True)
        cls.dll = ctypes.CDLL(str(lib))
        cls.fn = cls.dll.handle
        cls.fn.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_uint64]
        cls.fn.restype = ctypes.c_int

    @classmethod
    def tearDownClass(cls):
        if os.name == "nt":
            import _ctypes
            _ctypes.FreeLibrary(cls.dll._handle)
        cls.tmp.cleanup()

    def apply(self, pkt):
        buf = ctypes.create_string_buffer(pkt)
        action = self.fn(buf, len(pkt), 0x0102030405060708)
        return action, bytes(buf.raw[:len(pkt)])

    def test_unicast_reply_sequence_timestamp_and_checksums(self):
        for tags in [(), (0x8100,), (0x88a8,0x8100)]:
            pkt = frame(tags)
            action, reply = self.apply(pkt)
            self.assertEqual(action, 1)
            self.assertEqual(reply[:12], pkt[6:12]+pkt[:6])
            start = 14 + 4*len(tags)
            ip, udp = reply[start:start+20], reply[start+20:]
            self.assertEqual(reply[12:start], pkt[12:start])
            self.assertEqual(checksum(ip), 0)
            self.assertEqual(ip[12:], socket.inet_aton(SINK)+socket.inet_aton(ROUTER))
            self.assertEqual(checksum(ip[12:]+b"\0\x11\0\x24"+udp), 0)
            self.assertEqual(struct.unpack_from("!HH", udp), (PORT,33222))
            self.assertEqual(BEACON.unpack(udp[8:]), (TOKEN,33,0x0102030405060708))

    def test_other_traffic_and_truncated_frames_pass_unchanged(self):
        pkt = frame()
        for bad in [frame(token=b"x"*16), frame(dst="10.237.1.3"), frame(port=9000),
                    frame(fragment=8192),pkt[:-1]+b"\1", *(pkt[:n] for n in range(len(pkt)))]:
            self.assertEqual(self.apply(bad), (0,bad))

    def test_compact_request_produces_identical_full_reply(self):
        fn = self.dll.compact
        fn.argtypes = self.fn.argtypes
        for tags in [(), (0x8100,), (0x88a8,0x8100)]:
            full = frame(tags)
            ip = 14+4*len(tags)
            pkt = bytearray(full[:-8])
            pkt[ip+3], pkt[ip+25] = 48,28
            pkt[ip+10:ip+12] = b'\0\0'
            pkt[ip+10:ip+12] = struct.pack('!H',checksum(pkt[ip:ip+20]))
            buf = ctypes.create_string_buffer(bytes(pkt),len(full))
            self.assertEqual(fn(buf,len(pkt),0x0102030405060708),1)
            self.assertEqual(buf.raw,self.apply(full)[1])
            pkt[ip+28] ^= 1
            bad = ctypes.create_string_buffer(bytes(pkt),len(full))
            self.assertEqual(fn(bad,len(pkt),0),0)

    def test_paired_beacon_preserves_data_message_id_on_echo(self):
        pkt = frame()
        paired = pkt[:-8] + struct.pack('!II', 0x42415443, 918)
        action, reply = self.apply(paired)
        self.assertEqual(action, 1)
        self.assertEqual(BEACON.unpack(reply[-28:]), (TOKEN,33,0x0102030405060708))
        scheduled = pkt[:-8] + struct.pack('!II', 0x53000017, 918)
        self.assertEqual(self.apply(scheduled), (1,reply))
        for packet in (scheduled, reply):
            self.assertEqual(struct.unpack_from('!H', packet, 16)[0], 56)
            self.assertEqual(struct.unpack_from('!H', packet, 38)[0]-8, 28)
        for tag,flow in ((0,918),(0x42415443,0),(1234,918),(0x53000000,918),(0x53000017,0)):
            bad = pkt[:-8] + struct.pack('!II', tag, flow)
            self.assertEqual(self.apply(bad), (0,bad))


class ClockTests(unittest.TestCase):
    def test_offset_and_return_path_asymmetry(self):
        for offset in [20_000_000, -20_000_000]:
            cal = {"low":offset-1000,"high":offset+1000}
            for back in [4_000_000,40_000_000]:
                self.assertEqual(forward_bounds(100_000_000,115_000_000+offset,
                                 115_000_000+back,cal,cal), (14_999_000,15_001_000))

    def test_disjoint_and_impossible_intervals(self):
        a = dict(low=10, high=30)
        self.assertIsNone(forward_bounds(100,130,160,a,dict(low=31,high=51)))
        self.assertIsNone(forward_bounds(100,200,110,a,a))

    def test_udp_router_with_control_clock_and_delayed_feedback(self):
        ip = "127.0.0.1"
        done = threading.Event()
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as data, socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as clock:
            data.bind((ip, PORT))
            clock.bind((ip,0))
            def serve(sock, control):
                sock.settimeout(.05)
                while not done.is_set():
                    try:
                        packet, peer = sock.recvfrom(128)
                    except socket.timeout:
                        continue
                    rx = time.monotonic_ns()
                    key, seq, sent = BEACON.unpack(packet)
                    if control:
                        reply = CLOCK.pack(key,seq,sent,rx,time.monotonic_ns())
                    else:
                        time.sleep(.006)
                        reply = BEACON.pack(key,seq,rx)
                    sock.sendto(reply,peer)
            threads = [threading.Thread(target=serve,args=(s,c)) for s,c in [(data,False),(clock,True)]]
            for t in threads: t.start()
            try:
                report = capture({"sink-1":dict(router=ip,sink=ip,control=clock.getsockname())}, TOKEN, 4, 100)
                self.assertEqual([r["status"] for r in report["samples"]], ["ok"]*4)
                for row in report["samples"]:
                    self.assertGreater(row["reply_router_ns"]-row["tx_router_ns"],5_000_000)
            finally:
                done.set()
                for t in threads: t.join()


if __name__ == "__main__":
    unittest.main()
''',
'pico-beacon-stub/smoke_netns.py': r'''"""Root-only Ubuntu smoke test using two temporary network namespaces."""
import contextlib
import json
from pathlib import Path
import secrets
import statistics
import subprocess

from run_stub import running_stub

BASE = Path(__file__).resolve().parent


def call(*args):
    subprocess.run(args, check=True)


def main():
    key = secrets.token_hex(16)
    r, s = "pico-r-"+key[:6], "pico-s-"+key[:6]
    folder = Path("results")/("netns-"+key[:8])
    folder.mkdir(parents=True)
    print("Results:", folder.resolve(), flush=True)
    with contextlib.ExitStack() as stack:
        for ns in (r,s):
            call("ip","netns","add",ns)
            stack.callback(call,"ip","netns","del",ns)
            call("ip","-n",ns,"link","set","lo","up")
        for name, net in [("data","198.18.0"),("clock","198.18.1")]:
            call("ip","link","add","name",name+"r","netns",r,"type","veth","peer","name",name+"s","netns",s)
            for ns,dev,last in [(r,name+"r",1),(s,name+"s",2)]:
                call("ip","-n",ns,"addr","add",f"{net}.{last}/30","dev",dev)
                call("ip","-n",ns,"link","set",dev,"up")
        cfg = dict(session=key,mode="generic",router="198.18.0.1",sink="198.18.0.2",management="198.18.1.2")
        stub = ["ip","netns","exec",s,"/usr/bin/python3","-u",str(BASE/"stub.py")]
        ready = stack.enter_context(running_stub(stub,cfg,folder/"stub.log"))
        args = dict(session=key,hz=100,rounds=40,paths={"sink":dict(**cfg,control=ready["control"])})
        medians = []
        for phase in ("baseline","plus20"):
            if phase == "plus20":
                call("ip","netns","exec",r,"tc","qdisc","add","dev","datar","root","netem","delay","20ms")
            p = subprocess.run(["ip","netns","exec",r,"/usr/bin/python3",str(BASE/"router.py")],
                               input=json.dumps(args),capture_output=True,text=True,timeout=30)
            if p.returncode:
                raise RuntimeError(p.stderr)
            (folder/(phase+".json")).write_text(p.stdout)
            rows = json.loads(p.stdout)["samples"]
            if len(rows) != args["rounds"] or any(row["status"]!="ok" for row in rows):
                raise RuntimeError(f"{phase}: missing replies or invalid clocks; inspect {folder}")
            medians.append(statistics.median(row["forward_mid_ms"] for row in rows))
        delta = medians[1]-medians[0]
        print(f"One-way medians {medians[0]:.3f} ms and {medians[1]:.3f} ms. Change {delta:+.3f} ms.")
        if abs(delta-20)>5:
            raise SystemExit("FAIL: median change outside the 15..25 ms smoke-test window")
        print("PASS: kernel feedback followed the added forward delay")


if __name__ == "__main__":
    main()
''',
'pico-beacon-stub/stub.py': r'''"""Load the PICO XDP stub and answer separate management-clock requests."""
import ctypes as ct
import ctypes.util
import ipaddress
import json
import os
import select
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

CAL = struct.Struct("!16sIQ")
CAL_REPLY = struct.Struct("!16sIQQQ")


def interface_for(addr):
    rows = json.loads(subprocess.check_output(["ip", "-j", "-4", "address", "show"]))
    found = [r["ifname"] for r in rows if any(a["local"] == addr for a in r["addr_info"])]
    if len(found) != 1:
        raise ValueError(f"Expected one local interface for {addr}, found {found}")
    return found[0]


def configuration(router, sink, session):
    if len(session) != 16:
        raise ValueError("Expected a 16-byte session")
    fields = {"ROUTER_BYTES": ipaddress.IPv4Address(router).packed,
              "SINK_BYTES": ipaddress.IPv4Address(sink).packed, "SESSION_BYTES": session}
    return "".join("#define " + name + " {" + ",".join(map(str, data)) + "}\n"
                   for name, data in fields.items())


def attach(prog_fd, dev, mode):
    # libbpf's extensible options accept a prefix with zero-filled trailing fields.
    class Opts(ct.Structure):
        _fields_ = [("sz", ct.c_size_t), ("flags", ct.c_uint32)]
    lib = ct.CDLL(ctypes.util.find_library("bpf") or "libbpf.so.0", use_errno=True)
    fn = lib.bpf_link_create
    fn.argtypes = [ct.c_int, ct.c_int, ct.c_int, ct.POINTER(Opts)]
    fn.restype = ct.c_int
    opts = Opts(ct.sizeof(Opts), {"generic": 2, "native": 4}[mode])
    fd = fn(prog_fd, socket.if_nametoindex(dev), 37, ct.byref(opts))  # BPF_XDP
    if fd < 0:
        error = ct.get_errno() or -fd
        raise OSError(error, f"XDP link on {dev} ({mode}): {os.strerror(error)}")
    return fd


def serve(cfg, source):
    from bcc import BPF
    token = bytes.fromhex(cfg["session"])
    dev = interface_for(cfg["sink"])
    program = configuration(cfg["router"], cfg["sink"], token)
    program += source
    bpf = BPF(text=program)
    func = bpf.load_func("pico_ingress", BPF.XDP)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind((cfg["management"], 0))
        fd = attach(func.fd, dev, cfg["mode"])
        try:
            print(json.dumps(dict(ready=True, interface=dev, mode=cfg["mode"],
                                  control=control.getsockname())), flush=True)
            while True:
                ready, _, _ = select.select([control, sys.stdin], [], [])
                if sys.stdin in ready:
                    return
                data, peer = control.recvfrom(128)
                rx = time.monotonic_ns()
                if len(data) == CAL.size and data[:16] == token:
                    _, seq, tx = CAL.unpack(data)
                    control.sendto(CAL_REPLY.pack(token, seq, tx, rx, time.monotonic_ns()), peer)
        finally:
            os.close(fd)  # releases only this XDP link, including after SSH EOF


if __name__ == "__main__":
    cfg = json.loads(sys.stdin.readline())
    if len(sys.argv) == 3:
        cfg["management"] = sys.argv[1]
        source = sys.argv[2]
    else:
        directory = Path(__file__).resolve().parent
        source = (directory/"beacon.h").read_text()+"\n"+(directory/"ingress.c").read_text()
    serve(cfg, source)
''',
'pico-beacon-stub/ingress.c': r'''/* beacon.h and the experiment configuration are prepended by stub.py. */
#include <uapi/linux/bpf.h>
int pico_ingress(struct xdp_md *ctx)
{
    nsec arrival = bpf_ktime_get_ns();
    byte *data = (byte *)(long)ctx->data;
    byte *end = (byte *)(long)ctx->data_end;
#ifdef PICO_COMPACT_REQUEST
    int offset = beacon_ip_offset(data, end, 20);
    if (!offset)
        return XDP_PASS;
    if (bpf_xdp_adjust_tail(ctx, 8))
        return XDP_DROP;
    data = (byte *)(long)ctx->data;
    end = (byte *)(long)ctx->data_end;
    if (!expand_beacon(data, end, offset))
        return XDP_DROP;
    return beacon_reply(data, end, arrival) ? XDP_TX : XDP_DROP;
#else
    return beacon_reply(data, end, arrival) ? XDP_TX : XDP_PASS;
#endif
}
''',
'pico-beacon-stub/beacon.h': r'''/* PICO IPv4 beacon, UDP/49103, on a single experiment interface.
 * The loader supplies four router IP bytes, four sink IP bytes, and the session.
 * All multibyte packet fields are in network byte order. */
typedef unsigned char byte;
typedef unsigned int u32p;
typedef unsigned long long nsec;

static inline unsigned int word(const byte *p)
{
    return ((unsigned int)p[0] << 8) | p[1];
}

static inline void swap_byte(byte *a, byte *b)
{
    byte tmp = *a;
    *a = *b;
    *b = tmp;
}

/* 0 passes the original frame; 1 transmits the modified frame on the RX NIC. */
static __attribute__((always_inline)) inline int
beacon_ip_offset(byte *eth, byte *end, unsigned int payload_bytes)
{
    const byte router_ip[4] = ROUTER_BYTES;
    const byte sink_ip[4] = SINK_BYTES;
    const byte session[16] = SESSION_BYTES;
    if (eth + 14 > end)
        return 0;
    unsigned int protocol = word(eth + 12);
    byte *ip = eth + 14;
    int offset = 14;
#pragma unroll
    for (int i = 0; i < 2; i++) {
        if (protocol == 0x8100 || protocol == 0x88a8) {
            if (ip + 4 > end)
                return 0;
            protocol = word(ip + 2);
            ip += 4;
            offset += 4;
        }
    }
    /* 20 IPv4 + 8 UDP + 28 PICO. Ignore options and fragments. */
    if (protocol != 0x0800 || ip + 28 + payload_bytes > end || ip[0] != 0x45 ||
        ip[9] != 17 || word(ip + 2) != 28 + payload_bytes || (word(ip + 6) & 0x3fff))
        return 0;
#pragma unroll
    for (int i = 0; i < 4; i++) {
        if (ip[12+i] != router_ip[i] || ip[16+i] != sink_ip[i])
            return 0;
    }
    byte *udp = ip + 20;
    if (word(udp + 2) != 49103 || word(udp + 4) != 8 + payload_bytes)
        return 0;
    byte *payload = udp + 8;
#pragma unroll
    for (int i = 0; i < 16; i++) {
        if (payload[i] != session[i])
            return 0;
    }
    return offset;
}

/* All packet pointers must be reloaded after XDP grows the frame. */
static __attribute__((always_inline)) inline int
expand_beacon(byte *eth, byte *end, int offset)
{
    if (offset != 14 && offset != 18 && offset != 22)
        return 0;
    byte *ip = eth + offset;
    if (ip + 56 > end)
        return 0;
    ip[3] = 56;
    ip[25] = 36;
    ip[10] = ip[11] = 0;
    u32p sum = 0;
#pragma unroll
    for (int i = 0; i < 20; i += 2)
        sum += word(ip+i);
    sum = (sum & 65535) + (sum >> 16);
    sum = ~(sum + (sum >> 16)) & 65535;
    ip[10] = sum >> 8;
    ip[11] = (byte)sum;
#pragma unroll
    for (int i = 48; i < 56; i++)
        ip[i] = 0;
    return 1;
}

static __attribute__((always_inline)) inline int
beacon_reply(byte *eth, byte *end, nsec ingress_ns)
{
    int offset = beacon_ip_offset(eth, end, 28);
    if (offset != 14 && offset != 18 && offset != 22)
        return 0;
    byte *ip = eth + offset;
    if (ip + 56 > end)
        return 0;
    byte *udp = ip + 20, *payload = udp + 8;
    /* An application batch uses the same 32-bit sequence as the data and
     * tags the request with "BATC" and its nonzero 32-bit coflow. */
    u32p tag = ((u32p)word(payload+20) << 16) | word(payload+22);
    u32p flow = ((u32p)word(payload+24) << 16) | word(payload+26);
    /* Scheduled requests carry an S prefix and the target application ID. */
    int scheduled = (tag >> 24) == 0x53 && (tag & 0xffffffU);
    if (flow ? (tag != 0x42415443U && !scheduled) : tag != 0)
        return 0;
#pragma unroll
    for (int i = 0; i < 8; i++)
        payload[20+i] = (byte)(ingress_ns >> (56 - 8*i));
#pragma unroll
    for (int i = 0; i < 6; i++)
        swap_byte(eth+i, eth+6+i);
#pragma unroll
    for (int i = 0; i < 4; i++)
        swap_byte(ip+12+i, ip+16+i);
    swap_byte(udp, udp+2);
    swap_byte(udp+1, udp+3);
    /* Swapping IPs preserves the IPv4 header checksum. Compute the UDP
     * checksum over the pseudo-header and the entire modified datagram. */
    udp[6] = udp[7] = 0;
    u32p sum = 17 + 36;
#pragma unroll
    for (int i = 12; i < 20; i += 2)
        sum += word(ip+i);
#pragma unroll
    for (int i = 0; i < 36; i += 2)
        sum += word(udp+i);
    sum = (sum & 65535) + (sum >> 16);
    sum = (sum & 65535) + (sum >> 16);
    unsigned int checksum = (~sum) & 65535;
    if (!checksum)
        checksum = 65535;
    udp[6] = checksum >> 8;
    udp[7] = (byte)checksum;
    return 1;
}
''',
'pico-beacon-stub/README.md': r'''# PICO beacon feedback stub

## Live path inversion on Emulab

From pico-beacon-stub on the Ubuntu controller, run `python3 -u run_pico.py --inversion`.
The default inventory targets the old three-sink allocation. For a replacement allocation,
pass its verified inventory with `--inventory FILE`. Use `--install` on newly provisioned sinks.

After burst five the router checks for a fresh sink-3 reference and changes the existing
sink-1 forward netem delay from 15 to 65 ms. Sink-2 and sink-3 keep their settings.
The worker checks the dedicated egress interface and the existing delay-only netem
configuration before changing it. It reads the setting back and restores and checks
the original queue when the run exits. The predictor receives its normal XDP inputs.

On success, run.json contains switch.burst (one-based), switch.hold_ms, the lower and
upper switch latency bounds in milliseconds, and restoration_verified. Both bounds
use the router monotonic clock and bracket the change command and atomic publication.
A switch requires a fresh sink-1 reference and updated holds based on probes sent
after the change. Observations retain every later forecast so persistence can be inspected.
These latencies describe a step made between bursts. They measure recommended holds.

## Three-sink NTP experiment

Run `python3 run_pico.py --install` from this directory on the Ubuntu controller for the first deployment. Later runs can omit `--install`. The default inventory is `../pico-standalone/emulab.json`. It selects the VM router on port 28642 and all three sinks. The source is idle during probing. Use `--inventory PATH` to select another inventory with the same layout. Each sink needs passwordless sudo, matching Linux kernel headers, BCC and libbpf with XDP link support. The launcher checks the hostname, experiment IPs and selected ntpd peer on each participating host before attaching the stubs.

The defaults are ten bursts of 100 beacons at 100 Hz per sink. Each burst gets fresh four-timestamp management-path calibrations before and after its data-path probes. The interval calculation assumes each sink's clock offset stays within the envelope of the two calibrations throughout the burst. A failed calibration, disjoint endpoint intervals, and missing echoes leave the affected measurements unusable. The report retains raw exchanges and every attempted probe.

After each burst the router uses its final round's calibrated observations to predict the next burst by persistence. Every sink must have a usable sample from the same round within `--max-age-ms` (default 1000). PICO publishes a versioned delay vector and pairwise orderings. An overlapping pair has no established order. A uniquely separated slowest sink gives a reference and per-sink hold suggestions in nanoseconds. Clock intervals describe the observations underlying the forecast. Path changes after publication can exceed them.

On the router the service prints its feed location under `~/pico-runs/SESSION/latest.json` through the launcher. Read the file on the router and use the vector only for status `ready`, the expected session, and a router monotonic time before expiry. The file is replaced atomically. A missing or stale round revokes the previous vector. On normal exit the status is `stopped`. Consumers must check expiry even if the writer stops unexpectedly. Applying the suggested holds is a separate scheduler operation.

The controller saves inventory and NTP evidence in `run.json`, burst measurements and prediction scores in `observations.jsonl`, and published vectors in `delays.jsonl`. A prediction is scored only against later beacons sent during its lifetime. MAE uses the measured midpoint. The baseline freezes the first published delay vector and is scored on the same rows. Coverage counts identify omitted observations. Exit status 2 means partial measurement coverage or a suppressed publication.

For optional application reports about the **same beacon and timestamp boundaries**, run `python3 audit_claims.py RUN claims.jsonl`. Each JSON line contains `session`, `sink`, `seq`, and integer `claimed_forward_ns`. The audit compares claims against the trusted delay interval and reports contradictions, duplicates, invalid input and unverifiable claims. The predictor has no application-report input. An inconsistency alone does not establish intent.

Run the portable suite with `python3 -m unittest discover -v`. On a Linux test machine with iproute2, ping, BCC, compatible libbpf and matching kernel headers, run `sudo /usr/bin/python3 verify_netns.py`. It creates private namespaces, runs three real XDP stubs, and checks normal/inverted path delays, a forward step, a reverse-only change, complete loss on one branch and recovery. Test queues exist only in those namespaces. Per-phase JSON and stub logs are saved under `results/`.

## Earlier two-sink smoke runner

The first experiment measures forward delay from router-2 to the Linux ingress hook on each sink. It uses sink-1 and sink-2 in the single-cluster PICO topology. Each sink runs a managed eBPF stub. The sink application does not participate. The six anchor nodes are idle in this experiment.

## Run from the Ubuntu controller VM

Download the **allocation manifest** from the running experiment. Save it as manifest.xml next to this package. It contains the allocated SSH hostnames and the VM port for router-2. Use the same SSH account and key as for the DISCO smoke test.

```bash
unzip PICO-beacon-stub.zip
cd pico-beacon-stub
python3 -m unittest -v test_stub
python3 run_stub.py --manifest ../manifest.xml --user bmkiitm --install
```

The unit tests need a host C compiler (Ubuntu package `build-essential`). The last command installs Ubuntu 22.04 BCC and libbpf on the two sinks and adds matching kernel headers if absent. Later runs can omit `--install`. Set `PICO_SSH_KEY` if you use a nondefault SSH key. SSH must work in batch mode and both sinks must allow passwordless sudo. The router requires Python 3. The controller discovers each sink's experiment interface from its IP and streams the code over SSH.

The default sends 200 beacons to each sink at a target of 100 Hz per sink. Change the count or rate with `--rounds` and `--hz`. The sender records actual send times. The runner uses generic XDP for the first test. Use `--mode native` to request driver XDP on supported NICs. The result records the mode. Closing the stub releases its kernel link.

## Local Linux test with a known change

On an Ubuntu 22.04 VM that supports eBPF, install the local dependencies once:

```bash
sudo apt-get update
sudo apt-get install python3-bpfcc libbpf0 iproute2 build-essential linux-headers-$(uname -r)
sudo /usr/bin/python3 smoke_netns.py
```

This creates two temporary network namespaces and separate data and calibration links. It sends 40 beacons with the default path and then 40 after adding 20 ms on the forward data path. It checks that all replies have usable clock bounds and that the measured median increases by 15–25 ms. It removes the namespaces after the run. The CloudLab smoke command uses the existing branch delays. It does not change any queues.

## What the stub returns

The request and reply each carry 28 UDP payload bytes: 16 bytes of session ID, a 4-byte sequence number, and an 8-byte timestamp slot. A request puts zero in the slot. At XDP entry the sink reads its monotonic clock. A matching request gets that timestamp, reversed addresses and ports, and a new UDP checksum. XDP transmits the reply directly. IPv4 traffic outside the configured router, sink, session and UDP port 49103 continues up the stack. The parser supports plain Ethernet and up to two VLAN tags. It passes IPv4 options and fragmented packets through.

The router records its monotonic time just before UDP send. This includes router socket and egress queuing time. The sink records software ingress time. Generic XDP runs later in the Linux receive path than native driver XDP. Neither mode provides a NIC hardware arrival timestamp.

## One-way delay and output

On the management path, the router runs 16 four-timestamp clock exchanges before and after the beacon train per sink. Each exchange bounds the offset of the sink clock relative to the router. The scorer uses the tightest exchange at each end and the envelope between them, assuming the offset stays within that envelope during the short run. Disjoint before/after intervals invalidate the run for that sink. No clock is stepped.

For each valid reply the router subtracts its send time and the estimated clock offset from the ingress timestamp. The time the reply gets back to the router caps the upper bound. The output includes a midpoint and both ends of the uncertainty interval. These are retrospective measurements after the second calibration. Prediction and DISCO scheduling are separate stages.

Each run writes `results/beacons-.../beacons.json` with raw TX, RX and reply times, clock samples, per-beacon bounds, missing replies, and the XDP mode. Check both the usable count and the interval widths before interpreting differences between sinks. The kernel and network administrator on each sink are trusted to run the supplied stub. A session ID matches replies to this run and provides no host attestation.

## Code to review

| File | Responsibility |
|---|---|
| ingress.c | Read the ingress clock and choose XDP_TX or XDP_PASS. |
| beacon.h | Match the beacon, write its timestamp, and construct the reply. |
| stub.py | Load the program on the sink and serve management clock exchanges. |
| router.py | Send beacons, correlate feedback and calculate forward-delay intervals. |
| run_stub.py | Start and stop both sink stubs and collect the router results. |
''',
'pico-standalone/pico.py': r'''"""PICO direct-feedback probe, receiver, and versioned delay-vector publisher."""
import json
import select
import socket
import struct
import sys
import time
from contextlib import ExitStack


QUERY = struct.Struct("!16sI")
REPLY = struct.Struct("!16sIQ")
TIMESPEC = struct.Struct("=qq")
STAMP = 64  # Linux SO_TIMESTAMPNS_NEW
PORT = 49102


def receive(local_ip, router_ip, token):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, STAMP, 1)
        sock.bind((local_ip, PORT))
        print("READY", flush=True)
        while True:
            ready, _, _ = select.select([sys.stdin, sock], [], [], 90)
            if not ready or sys.stdin in ready:
                return
            data, stamps, flags, peer = sock.recvmsg(256, socket.CMSG_SPACE(TIMESPEC.size))
            if len(data) != QUERY.size or peer[0] != router_ip:
                continue
            nonce, seq = QUERY.unpack(data)
            if nonce != token:
                continue
            for level, kind, value in stamps:
                if level == socket.SOL_SOCKET and kind == STAMP and not flags & socket.MSG_CTRUNC:
                    sec, ns = TIMESPEC.unpack_from(value)
                    sock.sendto(REPLY.pack(token, seq, sec * 10**9 + ns), peer)
                    break
            else:
                raise RuntimeError("Linux kernel RX timestamp missing")


def delay_interval(tx, rx, router_offset, sink_offset):
    # Each offset is [sample epoch, lower, upper] for source time minus host time.
    raw = rx - tx
    return raw + sink_offset[1] - router_offset[2], raw + sink_offset[2] - router_offset[1]


def measure(tx, rx, reported, router_offset, sink_offset):
    clock_low, clock_high = delay_interval(tx, rx, router_offset, sink_offset)
    # A matching echo puts the sink RX between the router's send and reply.
    low = max(clock_low, 0)
    high = min(clock_high, reported - tx)
    return dict(tx_ns=tx, rx_ns=rx, available_ns=reported,
                raw_clock_low_ns=clock_low, raw_clock_high_ns=clock_high,
                low_ns=low, high_ns=high,
                estimate_ns=(low + high) // 2 if low <= high else None,
                status="ok" if low <= high else "clock-error")


def collect(sockets, token, seq, offsets):
    pending = dict(sockets)
    rows = {}
    for sock, sink in sockets.items():
        query = QUERY.pack(token, seq)
        sent = time.time_ns()
        sock.send(query)
        rows[sink] = dict(tx_ns=sent, status="missing")
    deadline = time.monotonic() + 0.40
    while pending:
        wait = deadline - time.monotonic()
        if wait <= 0:
            break
        ready, _, _ = select.select(list(pending), [], [], wait)
        for sock in ready:
            packet = sock.recv(256)
            reported = time.time_ns()
            if len(packet) != REPLY.size:
                continue
            nonce, sequence, rx = REPLY.unpack(packet)
            if nonce != token or sequence != seq:
                continue
            sink = pending.pop(sock)
            rows[sink] = measure(rows[sink]["tx_ns"], rx, reported, offsets["router-2"], offsets[sink])
    return rows


def snapshot(rows, decision, version, session):
    if not rows or any(row["status"] != "ok" or
                       not row["tx_ns"] <= row["available_ns"] <= decision for row in rows.values()):
        return None
    # Trusted direct-only prediction with trend disabled: latest available sample.
    estimates = {sink: row["estimate_ns"] for sink, row in rows.items()}
    return dict(schema="pico.delay.v1", session=session, version=version,
                decision_router_ns=decision, delay_ns=estimates,
                clock_low_ns={sink: row["low_ns"] for sink, row in rows.items()},
                clock_high_ns={sink: row["high_ns"] for sink, row in rows.items()},
                probe_age_ns={sink: decision-row["tx_ns"] for sink, row in rows.items()})


def probe(token, rounds, offsets, paths):
    with ExitStack() as stack:
        sockets = {}
        for sink, path in paths.items():
            sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            sock.bind((path["router_ip"], 0))
            sock.connect((path["sink_ip"], PORT))
            sockets[sock] = sink
        version = 0
        for seq in range(1, rounds + 1):
            start = time.monotonic()
            rows = collect(sockets, token, seq, offsets)
            decision = time.time_ns()
            advice = snapshot(rows, decision, version + 1, token.hex())
            if advice:
                version += 1
            print(json.dumps(dict(seq=seq, decision_ns=decision, samples=rows, snapshot=advice)), flush=True)
            if seq < rounds:
                time.sleep(max(0, 0.2 - (time.monotonic() - start)))


if __name__ == "__main__":
    mode, key, *args = sys.argv[1:]
    if mode == "receive":
        receive(*args, token=bytes.fromhex(key))
    elif mode == "probe":
        config = json.loads(sys.stdin.readline())
        probe(bytes.fromhex(key), int(args[0]), config["offsets"], config["paths"])
''',
'pico-standalone/disco_holds.py': r'''"""
disco.py -- hold computation. Implement compute_holds.

This module must not know any path delay. It only turns a prediction vector into
holds. (The verifier fails this file if it mentions netem, tc qdisc, NOMINAL or
DELAY_BUDGET.)
"""


def compute_holds(pred_ns: dict) -> tuple:
    """pred_ns: {receiver: predicted forward delay in ns}. Return (reference, holds).

    reference = the receiver with the largest prediction; on a tie, the
                lexicographically smallest name among the tied receivers.
    holds     = {r: int(pred_ns[reference] - pred_ns[r]) for every r}
                every value >= 0, holds[reference] == 0.
    Raise ValueError if pred_ns is empty.
    """
    if not pred_ns:
        raise ValueError("pred_ns is empty")
    top = max(pred_ns.values())
    reference = min(r for r in pred_ns if pred_ns[r] == top)
    ref_val = pred_ns[reference]
    holds = {r: int(ref_val - pred_ns[r]) for r in pred_ns}
    return (reference, holds)
''',
'pico-standalone/emulab.json': r'''{
  "user": "bmkiitm",
  "host_aliases": {
    "router-2": ["pcvm554-1.emulab.net"]
  },
  "nodes": {
    "source": ["pc427.emulab.net", 22],
    "router-2": ["pc554.emulab.net", 28642],
    "sink-1": ["pc506.emulab.net", 22],
    "sink-2": ["pc434.emulab.net", 22],
    "sink-3": ["pc417.emulab.net", 22]
  },
  "paths": {
    "sink-1": {"router_ip": "10.237.1.1", "sink_ip": "10.237.1.2"},
    "sink-2": {"router_ip": "10.237.2.1", "sink_ip": "10.237.2.2"},
    "sink-3": {"router_ip": "10.237.3.1", "sink_ip": "10.237.3.2"}
  }
}
''',
'pico-standalone/read_shadow.py': r'''"""Example offline DISCO consumer for the PICO delay-vector interface."""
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
''',
}

def install(dest):
    old = {
        "pico-beacon-stub/ingress.c": {"8387fc85eee70f7a6b30e1eef3fa3b16b86409d51fba14fa75af7e86b0f4d35e"},
        "pico-beacon-stub/continuous.py": {"3510675dba637b865c6829b8e1b067f1ad1a45b6252aaf6afdd0e5479567fd1e"},
        "pico-beacon-stub/test_stub.py": {"42561abf3dbeb463eacda26b1f4177f179964fb018853d248744514fcf88bac6", "79b812fc8547665cf4def64d53d96796a68f9808d02e6877746f5b58a842b9d5", "87ccd44ae0bdb679449713e52bb8b3dc66b82e2c9edd6f2b26600f8c6de7b9cd"},
        "pico-beacon-stub/beacon.h": {"8f555ca2acc71ee916a8ab2c44a9923195792b7275dded84f9eadf3b4947fa15", "0fad49ca9cd490e7e13658830fa9ab1eca7504a13637f57e70e48f1d179ec7eb", "2542ae3db99b152255e858fe29a613a18cc1df5d73cc59b38b00b9c97d1a8312"},
        "pico-beacon-stub/inversion.py": {"1e51dc2fd8ba95aa5ac3615475b2ba7662e9bad69f01d0a8fa3da68bf9d2643d"},
        "pico-beacon-stub/router.py": {"af3cf716a718266b05d5dde53d3df3cb39d3389f06c5173a5724cc3105e038ac", "d704e597c0515945d554d06ca8031b073db7b2d5680c7b0719dc2bc383557eff", "ab6896d15e867be262f8483bad581e8d37f74275bff90342fc7edad1142efd0f"},
        "pico-beacon-stub/service.py": {"c5f154504a83947f4a2176f8de4efac8ada6fcab4c8ea7b9ad7e417be81a3400", "440c0116e54ba208007c0de80d69d585fc71167fecf57a9d86277c3caa3aa309", "22b8b0019047e42c7c6b3a50a8ed9b783e1317f2ea8824b2d41e16165db7b464", "2f7460f44c13d696cc4377a0b1cdb975e2daf74bfe26daae9995c3808562dc72", "5126848e9646849d0e1da4cd50f6562fe1fea94c64be013834bae0516546e6e3"},
        "pico-beacon-stub/README.md": {"57a3af6afb60736d1edcacb89948bd55ae56389cd7c192694d4a63577a5270cf"},
        "pico-beacon-stub/run_stub.py": {"0d87120e7d14f443681e33512f6b30cf619adf81a307dadb833f2b89dbf0a65a"},
        "pico-beacon-stub/run_pico.py": { "d617447d27fb4ffc83c9c4b355aa199f4f6020503dddbfd3513709483e9ff729", "5ffd549f3884c8357854160356a000c39c4825ac812fff7ad26ae5c7ae39dd09", "1cb05ed14b5b1772d682605584d3413b2ae1fd2845deb8ef056f2047eccf4a52" },
        "pico-beacon-stub/test_service.py": {"dd9689f27304a0c1303898652a7023987e4c9a3e76a11fbd2c4bb0928815c60f"},
        "pico-standalone/emulab.json": {"137b2da337d27d397ee52c07dd9ab2e9d5fd3e669ebda9b9b096279df58e11c2"},
    }
    updates = []
    for name, contents in FILES.items():
        target = dest / name
        data = contents.encode("utf-8")
        if target.exists():
            current = target.read_bytes().replace(b"\r\n", b"\n")
            if current == data:
                continue
            if hashlib.sha256(current).hexdigest() not in old.get(name, ()):
                print("Keeping locally changed file:", target)
                continue
        updates.append((target, data))
    for target, data in updates:
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as f:
            temp = Path(f.name)
            try:
                f.write(data)
                f.close()
                os.replace(temp, target)
            finally:
                f.close()
                if temp.exists():
                    temp.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", nargs="?", default="pico-xdp-emulab", type=Path)
    parser.add_argument("--fresh", action="store_true",
                        help="start with clean sources and move the existing installation to a sibling backup")
    args = parser.parse_args()
    dest = args.destination.absolute()
    if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
        parser.error(f"Expected an installation directory at {dest}")
    if args.fresh and dest.exists():
        dest = dest.resolve()
        if dest == Path.cwd() or dest in Path.cwd().parents or not (dest / "pico-beacon-stub").is_dir():
            parser.error(f"Choose a PICO installation directory outside the current directory's ancestors: {dest}")
        with tempfile.TemporaryDirectory(dir=dest.parent, prefix=".pico-install-") as staging:
            clean = Path(staging) / "new"
            install(clean)
            backup = dest.with_name(dest.name + ".backup-" + uuid.uuid4().hex[:12])
            dest.rename(backup)
            try:
                clean.rename(dest)
            except OSError:
                backup.rename(dest)
                raise
            print("Previous installation and results:", backup)
    else:
        install(dest)
    print("PICO sources ready in", dest)

if __name__ == "__main__":
    main()
