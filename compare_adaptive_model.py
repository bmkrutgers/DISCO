"""Controlled timing model of the three live arms. All times on one ideal clock.

Each of 16 paths has 1 ms base delay and up to 0.3 ms of deterministic jitter.
The reverse path is 1 ms. The model samples the forward delay at transmission,
brackets probe ingress on a 50 ms clock-sampling grid, and uses the project's
CloudEx-style release controller. Host scheduling, drops, reference withdrawal,
and qdisc service overhead are outside the model.
"""
import argparse
import csv
import heapq
from bisect import bisect_right
from math import ceil, sin
from pathlib import Path
from statistics import median

from disco_udp import AdaptiveRelease
from pico_adaptive_probes import AdaptiveProbes

MS = 1_000_000
PERIOD = 40 * MS
ROLES = range(16)
ARMS = ('disco-adaptive', 'disco-fixed', 'cloudex-style')


def trial(arm, skew, interval, repeat, changing):
    app_period = interval * MS
    start = 1008 * app_period  # Complete 320 ms probe blocks for all three app periods.
    end = start + 40_000 * MS
    # Same path trace and application phase for all three arms in a repeat.
    phase = ((7 + 13*repeat) % interval) * MS
    changes = (list(range(start + (4213+137*repeat)*MS, end-1000*MS, 5000*MS))
               if changing else [])
    def delay(role, t):
        extra = skew if role == 15 else 0
        if role == 0 and bisect_right(changes, t) % 2:
            extra = skew + 10
        jitter = .15 * (1 + sin(t / 19_700_000 + role*2.1 + repeat))
        return round((1 + extra + jitter)*MS)

    cadence = AdaptiveProbes(0, app_period)
    release = AdaptiveRelease(16, initial_ms=skew+10)
    reports, receipts = [], []
    holds = None
    gaps, completions = [], []
    counts = [0]*len(changes)
    misses = [0]*len(changes)
    second_aligned = 0
    seq = message = previous = now = 0
    measured_counts = [0]*16
    next_app = phase
    last_report = 0
    while True:
        due = (cadence.due(seq, previous, now, phase if message else None)
               if arm=='disco-adaptive' else seq*PERIOD)
        now = max(now, min(due, next_app, reports[0][0] if reports else end,
                           receipts[0][0] if receipts else end))
        if now >= end:
            break
        while reports and reports[0][0] <= now:
            _, _, sends, values = heapq.heappop(reports)
            slow = max(values)
            holds = [((slow-d+MS//2)//MS)*MS for d in values]
            if arm=='disco-adaptive':
                cadence.observe(now, [dict(sink=r, status='ok', tx_router_ns=sends[r],
                                           reply_router_ns=sends[r]+values[r]+MS,
                                           forward_mid_ms=values[r]/MS) for r in ROLES])
        while receipts and receipts[0][0] <= now:
            _, msg, receiver, late = heapq.heappop(receipts)
            release.receipt(0, msg, late)
        if due <= now:
            sends = dict.fromkeys(ROLES, now)
            values = [delay(r, sends[r]) for r in ROLES]
            latest_ingress = max(sends[r]+values[r] for r in ROLES)
            bracket = ((latest_ingress+50*MS-1)//(50*MS))*(50*MS)
            available = max(latest_ingress+MS, bracket, last_report)
            heapq.heappush(reports, (available, seq, sends, values))
            last_report = available
            previous = now
            seq += 1
            for r in ROLES:
                measured_counts[r] += start <= sends[r] < end
        if next_app <= now:
            message += 1
            next_app += app_period
            cloud = arm == 'cloudex-style'
            if holds is None and not cloud:
                if now >= start:
                    raise RuntimeError('Warm-up failed to produce a plan')
                continue
            access = []
            for r in ROLES:
                sent = now if cloud else now + holds[r]
                arrived = sent + delay(r, sent)
                stamp = max(arrived, now + release.headroom_ns) if cloud else arrived
                access.append(stamp)
                if cloud:
                    heapq.heappush(receipts, (stamp+MS, message, r, int(arrived>now+release.headroom_ns)))
            if now >= start:
                gap = (max(access)-min(access))/MS
                gaps.append(gap)
                completions.append((max(access)-now)/MS)
                i = bisect_right(changes, now)-1
                if i >= 0 and counts[i] < 10:
                    counts[i] += 1
                    misses[i] += gap > 1
                    if counts[i] == 2 and gap <= 1:
                        second_aligned += 1
    if set(measured_counts) != {1000} or any(n != 10 for n in counts):
        raise RuntimeError(f'Incomplete comparison window: {measured_counts} beacons, {counts}')
    return dict(arm=arm, skew_ms=skew, app_ms=interval, repeat=repeat,
                condition='changing' if changing else 'stable', updates=len(gaps),
                probes_per_receiver=measured_counts[0], post_change_updates=sum(counts),
                post_change_misses=sum(misses), second_offers=len(changes),
                second_offers_aligned=second_aligned, aligned=sum(g<=1 for g in gaps),
                completion_p50_ms=round(median(completions), 3),
                gap_p99_ms=round(sorted(gaps)[ceil(.99*len(gaps))-1], 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    rows = [trial(arm, skew, interval, rep, changing)
            for skew in (40,80,140,200) for interval in (20,40,80)
            for changing in (False,True) for rep in range(3) for arm in ARMS]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
