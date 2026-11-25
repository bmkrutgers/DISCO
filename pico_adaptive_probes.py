"""Schedule group beacons with eight rounds per 320 ms at the 25 Hz budget."""


class AdaptiveProbes:
    def __init__(self, start_ns, app_period_ns, probe_period_ns=40_000_000):
        self.start = start_ns
        self.app_period = app_period_ns
        self.period = probe_period_ns
        self.spacing = probe_period_ns // 4
        # Reserve a slot for every round even after a burst. Allow more phase
        # adjustment when the application has more time between updates.
        self.slack = min(self.period-self.spacing, max(self.spacing, app_period_ns-self.period))
        self.lead = None
        self.holds = None
        self.burst_until = start_ns
        self.stable = 0

    def observe(self, now, samples):
        """Use a complete, clock-bracketed report only after it is available."""
        if not samples or any(row['status'] != 'ok' for row in samples):
            self.stable = 0
            self.burst_until = now + self.app_period
            return
        feedback = max(now - row['tx_router_ns'] for row in samples)
        self.lead = feedback if self.lead is None else (3*self.lead + feedback)//4
        delays = {r['sink']:round(r['forward_mid_ms'] * 1e6) for r in samples}
        slow = max(delays.values())
        holds = {role:slow - delay for role,delay in delays.items()}
        if self.holds is not None and max(abs(h - self.holds[r]) for r,h in holds.items()) >= 1_000_000:
            self.stable = 0
            self.burst_until = now + max(self.app_period, self.lead)
        else:
            self.stable = min(4, self.stable + 1)
        self.holds = holds

    def due(self, seq, previous_send, now, app_epoch):
        """Choose the phase within this round's reserved slot."""
        start = self.start + seq*self.period
        if not seq:
            return start
        earliest = max(start, previous_send + self.spacing)
        latest = start + self.slack
        if now < self.burst_until:
            desired = earliest
        else:
            gap = min(2*self.period, max(self.spacing, self.app_period) + self.stable*self.spacing)
            desired = previous_send + gap
            if app_epoch is not None and self.lead is not None:
                # Aim to finish one ms before an application tick. The tick can
                # be several updates away when feedback is slow.
                phase = app_epoch - self.lead - 1_000_000
                desired -= (desired - phase) % self.app_period
        return max(earliest, min(desired, latest))

