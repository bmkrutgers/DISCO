"""Two priority probes per path, scheduled ahead of each application tick."""
import heapq
import select
import threading
import time
from collections import OrderedDict

from router import BEACON


class TargetTables:
    """Called under the publication lock. Only keep tables for the current reference."""

    def __init__(self):
        self.tables = {}
        self.reference = None

    def publish(self, key, vector, now):
        reference = vector.get('reference') if vector and not vector.get('withdrawn') else None
        if reference is None or reference != self.reference:
            self.tables.clear()
        self.reference = reference
        self.tables = {k:v for k,v in self.tables.items() if v['expires_router_ns'] >= now}
        if reference and all(key) and vector['expires_router_ns'] >= now:
            self.tables[key] = vector

    def choose(self, key, latest, now):
        table = self.tables.pop(key, None)
        if table and now <= table['expires_router_ns']:
            return table
        return latest


class ProbeCalendar:
    def __init__(self, period_ns, gap_ns, timeout_ns):
        self.period = period_ns
        self.gap = gap_ns
        self.timeout = timeout_ns
        # Allow a closing management-clock sweep after both probe replies.
        self.clock_margin = 65_000_000
        self.horizon = self.timeout + self.clock_margin + self.gap + self.period
        self.origin = None
        self.phase = None
        self.phase_error = 0
        self.lock = threading.Lock()

    def start(self, now):
        self.origin = now + self.horizon

    def reserve(self, flow, count):
        with self.lock:
            ahead = time.monotonic_ns() + self.horizon + self.period - self.origin
            first = (ahead + self.period-1)//self.period
            self.phase = (first, first+count, flow)
            self.phase_error = 0
            return self.origin + first*self.period

    def identifiers(self, index):
        with self.lock:
            if self.phase:
                first, end, flow = self.phase
                if first <= index < end:
                    return flow, index-first+1
        return 0, 0

    def observe_offer(self, flow, message, created):
        with self.lock:
            if self.phase and flow == self.phase[2]:
                nominal = self.origin + (self.phase[0]+message-1)*self.period
                residual = max(-self.period//2, min(self.period//2, created-nominal))
                self.phase_error = (3*self.phase_error + residual)//4

    def predict(self, index):
        with self.lock:
            correction = self.phase_error if self.phase and self.phase[0] <= index < self.phase[1] else 0
            return self.origin + index*self.period + correction

    def sends(self, index, estimates, tick=None, per_path=True):
        if tick is None:
            tick = self.predict(index)
        common = None if per_path else sum(min(self.timeout,rtt) for rtt in estimates.values())//len(estimates)
        for role, rtt in estimates.items():
            lead = min(self.timeout,rtt) if per_path else common
            second = tick - self.clock_margin - lead
            yield second-self.gap, 2*index, role
            yield second, 2*index+1, role


def pump(cfg, socks, clocks, stopped, output, on_reply):
    from continuous import ProbeGroup
    calendar = cfg['_probe_calendar']
    calendar.start(time.monotonic_ns())
    token = bytes.fromhex(cfg['session'])
    peers = {role:sock for sock,role in socks.items()}
    estimates = {role:calendar.period for role in peers}
    groups, sends = OrderedDict(), []
    index = 0
    age_limit = cfg['max_age_ms']*1_000_000
    while not stopped.is_set():
        now = time.monotonic_ns()
        while index < cfg['bursts'] and calendar.origin + index*calendar.period-calendar.horizon <= now:
            group = ProbeGroup(clocks())
            group.target = calendar.predict(index)
            group.flow, group.message = calendar.identifiers(index)
            groups[index] = group
            for entry in calendar.sends(index, estimates, group.target, cfg.get('per_path_offsets',True)):
                heapq.heappush(sends, entry)
            index += 1
        while sends and sends[0][0] <= time.monotonic_ns():
            due, seq, role = heapq.heappop(sends)
            group = groups[seq//2]
            # Exercise the same XDP format during bootstrap and between phases.
            tag = 0x53000000 | (group.message or 0xffffff)
            packet = BEACON.pack(token, seq, tag << 32 | (group.flow or 0xffffffff))
            if cfg.get('burst_request_bytes') == 20:
                packet = packet[:20]
            before = clocks()[role]
            stamp = time.monotonic_ns()
            try:
                peers[role].send(packet)
            except ConnectionRefusedError:
                pass
            group.sent[seq,role] = stamp, before
        while groups:
            idx, group = next(iter(groups.items()))
            latest = clocks()
            if len(group.sent) != 2*len(peers):
                break
            if not group.ready(latest) and time.monotonic_ns() < group.target + calendar.timeout:
                break
            report = group.report(latest, age_limit)
            report.update(scheduled_tick_ns=group.target, target_coflow=group.flow, target_message=group.message)
            output.put_nowait(report)
            del groups[idx]
        if not groups and index == cfg['bursts']:
            return
        wake = time.monotonic_ns()+5_000_000
        if sends:
            wake = min(wake, sends[0][0])
        if index < cfg['bursts']:
            wake = min(wake, calendar.origin+index*calendar.period-calendar.horizon)
        readable, _, _ = select.select(list(socks), [], [], max(0,(wake-time.monotonic_ns())/1e9))
        for sock in readable:
            try:
                data = sock.recv(128)
            except ConnectionRefusedError:
                continue
            seen = time.monotonic_ns()
            if len(data) != BEACON.size:
                continue
            session, seq, rx = BEACON.unpack(data)
            role = socks[sock]
            group = groups.get(seq//2)
            key = seq,role
            if session != token or not rx or not group or key not in group.sent or key in group.replies:
                continue
            group.replies[key] = rx,seen
            group.last_ingress[role] = max(rx, group.last_ingress.get(role,0))
            sent, before = group.sent[key]
            estimates[role] = (3*estimates[role] + seen-sent)//4
            if on_reply and before and 0 <= sent-before['t4'] <= age_limit:
                on_reply(role,seq,sent,rx,seen,before)
