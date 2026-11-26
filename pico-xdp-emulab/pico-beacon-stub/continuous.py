"""Continuous UDP beacons with independent management-clock sampling."""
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
