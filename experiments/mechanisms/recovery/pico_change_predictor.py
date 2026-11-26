"""Causal hold forecasts and the original switch-time model used in legacy replay."""
from collections import deque
from math import isqrt
from typing import NamedTuple

from disco_udp import pico_plan


class WithdrawalRecovery:
    """Keep opening-clock measurements while replies for adjacent rounds interleave."""
    def __init__(self, roles, max_age_ns):
        self.roles = tuple(roles)
        self.max_age = max_age_ns
        self.rounds = {}
        self.trigger = None
        self.plan = None
        self.high_seq = -1

    def reply(self, role, seq, sent, bounds):
        if seq > self.high_seq:
            self.high_seq = seq
            self.rounds = {n:g for n,g in self.rounds.items() if n >= seq-16}
        if bounds is None or seq < self.high_seq-16:
            return
        self.rounds.setdefault(seq,{})[role] = (sent,*bounds)
        if self.trigger and seq in self.trigger['sequences'] and not self.plan:
            self.prepare()

    def withdraw(self, trigger):
        self.trigger = trigger
        self.plan = None
        self.prepare()

    def prepare(self):
        groups = [self.rounds.get(n,{}) for n in self.trigger['sequences']]
        if len(groups)!=2 or any(len(g)!=len(self.roles) for g in groups):
            return
        refs = []
        for g in groups:
            ref = max(self.roles,key=lambda r:g[r][1])
            if any(g[ref][1]<=g[r][2] for r in self.roles if r!=ref):
                return
            refs.append(ref)
        if refs[0]!=refs[1] or refs[0]==self.trigger['reference']:
            return
        delays = [sum(g[r][1]+g[r][2] for g in groups)//4 for r in self.roles]
        holds = [((max(delays)-d+500_000)//1_000_000)*1000 for d in delays]
        if max(holds)<=500_000:
            oldest = min(g[r][0] for g in groups for r in self.roles)
            self.plan = self.roles.index(refs[0]), holds, oldest

    def confirm(self, vector):
        if not self.trigger or not vector or not vector['reference']:
            return
        last = max(self.trigger['sequences'])
        if vector['source_seq']>last or (vector['source_seq']==last and
                                         vector['reference']!=self.trigger['reference']):
            self.trigger = self.plan = None

    def choose(self, now, period, recovering):
        if self.plan:
            ref, holds, oldest = self.plan
            expiry = oldest+self.max_age
            if now < expiry:
                return ref,holds,'ready','provisional',min(expiry,now+period),''
        if recovering:
            return 0,[0]*len(self.roles),'ready','zero-withdrawn',now+period,''
        return 0,[0]*len(self.roles),'withdrawn','missing-plan','',''


class HoldForecast(NamedTuple):
    version: object
    current: tuple
    after: tuple
    next_switch: int
    uncertainty: int
    flight: int
    changes: int
    oldest_probe: int
    expires: int


class WeightedPlans:
    """Update statistics on publication. The sender reads an immutable forecast."""

    def __init__(self, roles, session):
        self.roles = tuple(roles)
        self.session = session
        self.snapshot = None
        self.last_probe = self.reference = self.last_switch = None
        self.reference_probe = self.switch_resolution = 0
        self.changes = self.weight = self.total = self.squares = 0
        self.transitions = {}

    def observe(self, vector, now):
        _, _, status = pico_plan(vector, self.roles, now, 1000, self.session, 'disco')
        if status not in ('ready', 'unresolved'):
            return
        probe = oldest_probe_ns(vector)
        if self.last_probe is not None and probe <= self.last_probe:
            return
        reference = vector['reference']
        delays = tuple(vector['delay_ns'][r] for r in self.roles)
        if any(type(d) is not int or d < 0 for d in delays):
            raise ValueError('Invalid path delay')
        slow = max(delays)
        raw = tuple(slow-d for d in delays)
        if (max(raw)+500_000)//1_000_000 > 500:
            return
        current = (tuple((7*x+y)/8 for x,y in zip(raw, self.snapshot.current))
                   if self.snapshot else raw)
        if reference is not None and self.reference is not None and self.reference != reference:
            self.changes += 1
            switch = (self.reference_probe + probe)//2
            self.switch_resolution = (probe - self.reference_probe + 1)//2
            if self.last_switch is not None:
                period = switch - self.last_switch
                w = self.changes - 1
                self.weight += w
                self.total += w * period
                self.squares += w * period**2
            self.last_switch = switch
            weight, sums = self.transitions.get(self.reference, (0, (0,)*len(raw)))
            self.transitions[self.reference] = (
                weight + self.changes,
                tuple(y + self.changes*x for x,y in zip(raw, sums)))
        self.last_probe = probe
        if reference is not None:
            self.reference, self.reference_probe = reference, probe
        weight, sums = self.transitions.get(self.reference, (0, ()))
        after = tuple(x/weight for x in sums)
        expected = uncertainty = 0
        if after and self.weight:
            period = self.total//self.weight
            variance = (self.weight*self.squares - self.total**2)//self.weight**2
            uncertainty = max(1_000_000, isqrt(variance), self.switch_resolution)
            expected = self.last_switch + period
            if probe > expected + uncertainty:
                expected = 0
        self.snapshot = HoldForecast(vector['version'], current, after, expected, uncertainty,
                                     slow, self.changes, probe, vector['expires_router_ns'])

    def choose(self, snapshot, vector, now, period_ns, adaptive, recovering=False):
        if adaptive:
            ref, holds, status = pico_plan(vector, self.roles, now, 1000, self.session, 'disco')
            if not recovering or (status == 'ready' and vector['expires_router_ns'] >= now + period_ns):
                return (ref, holds, status, 'measured' if status == 'ready' else 'missing-plan',
                        vector['expires_router_ns'] if vector else '', vector['version'] if vector else '')
        if snapshot is None or now >= snapshot.expires:
            origin = 'zero-no-history' if snapshot is None else 'zero-expired'
            return 0, [0]*len(self.roles), 'ready', origin, now + period_ns, ''
        mix = 0
        if snapshot.next_switch:
            width = 2*snapshot.uncertainty
            mix = min(1, max(0, (now + snapshot.flight - snapshot.next_switch
                                  + snapshot.uncertainty)/width))
        estimates = ([(1-mix)*a + mix*b for a,b in zip(snapshot.current, snapshot.after)]
                     if mix else snapshot.current)
        ref = min(range(len(estimates)), key=estimates.__getitem__)
        holds = [int((x-estimates[ref]+500_000)//1_000_000)*1000 for x in estimates]
        return ref, holds, 'ready', 'weighted', min(now + period_ns, snapshot.expires), snapshot.version


def oldest_probe_ns(vector):
    return vector['decision_router_ns'] - max(vector['probe_age_ns'].values())


class ChangePredictor:
    """Estimate the next switch time. Newer inter-switch intervals get more weight."""

    def __init__(self):
        self.reference = None
        self.last_probe = None
        self.last_switch = None
        self.intervals = deque(maxlen=4)
        self.next_ns = None
        self.margin_ns = None

    def observe(self, vector):
        if not vector or not vector.get('reference') or vector.get('withdrawn'):
            return
        probe = oldest_probe_ns(vector)
        if self.last_probe is not None and probe <= self.last_probe:
            return
        reference = vector['reference']
        if self.reference is not None and reference != self.reference:
            switch = (self.last_probe + probe) // 2
            if self.last_switch is not None:
                self.intervals.append(switch - self.last_switch)
            self.next_ns = self.margin_ns = None
            if len(self.intervals) >= 2:
                weights = range(1, len(self.intervals) + 1)
                period = sum(w*x for w,x in zip(weights, self.intervals)) // sum(weights)
                margin = max((probe-self.last_probe)//2, max(abs(x-period) for x in self.intervals))
                # Abstain when the observed timing is irregular or poorly resolved.
                if margin <= period // 10:
                    self.next_ns = switch + period
                    self.margin_ns = margin
            self.last_switch = switch
        self.last_probe = probe
        self.reference = reference

    def at_risk(self, now, flight_ns):
        return (self.next_ns is not None and now <= self.next_ns + self.margin_ns
                and now + flight_ns >= self.next_ns - self.margin_ns)
