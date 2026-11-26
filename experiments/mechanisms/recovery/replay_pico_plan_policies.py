"""Replay the original gates or the revised sender decisions on recorded source clocks."""
import argparse
from bisect import bisect_right
from collections import Counter
import csv
import json
from math import ceil
from pathlib import Path
from time import perf_counter_ns

from disco_udp import pico_plan
from pico_change_predictor import ChangePredictor, WeightedPlans, oldest_probe_ns


def publications(folder):
    events = []
    with (folder/'observations.jsonl').open() as stream:
        for line in stream:
            event = json.loads(line)
            events.append((event['published_source_ns'], 'publish', event['forecast']))
            withdrawal = event.get('withdrawal') or {}
            if 'withdrawn_source_ns' in withdrawal:
                events.append((withdrawal['withdrawn_source_ns'], 'withdraw', withdrawal['version']))
    return sorted(events, key=lambda item: item[0])


def timeline(folder):
    predictor = ChangePredictor()
    vector = None
    times, states = [], []
    for timestamp, kind, value in publications(folder):
        if kind == 'publish':
            vector = value
            predictor.observe(vector)
        else:
            if not vector or vector['version'] != value:
                raise ValueError('Withdrawal does not match published plan')
            vector = dict(vector, withdrawn=True)
        times.append(timestamp)
        states.append((vector, predictor.next_ns, predictor.margin_ns))
    return times, states


def revised_decisions(folder):
    meta = json.loads((folder/'run.json').read_text())
    model = WeightedPlans(meta['roles'], meta['session'])
    events = iter(publications(folder))
    event = next(events, None)
    vector = None
    adaptive = meta['arm'] == 'disco-adaptive'
    period = meta['interval_ms'] * 1_000_000
    recovering = False
    origins = Counter()
    elapsed = []
    skipped = original = previous_skips = worst = original_worst = 0
    with (folder/'manifest.csv').open() as stream:
        offers = (row for row in csv.DictReader(stream) if row['receiver'] == '0')
        for message, row in enumerate(offers, 1):
            if int(row['message_id']) != message:
                raise ValueError(f'Out-of-order offer in {folder}')
            now = int(row['created_mono_ns'])
            while event and event[0] <= now:
                stamp, kind, val = event
                if kind == 'publish':
                    vector = val
                    model.observe(vector, stamp)
                elif vector and vector['version'] == val:
                    vector = dict(vector, withdrawn=True)
                event = next(events, None)
            start = perf_counter_ns()
            ref, holds, status, origin, _, _ = model.choose(
                model.snapshot, vector, now, period, adaptive, recovering)
            elapsed.append(perf_counter_ns()-start)
            if len(holds) != len(meta['roles']) or holds[ref] or min(holds) < 0 or max(holds) > 500_000:
                raise ValueError('Unusable hold plan')
            origins[origin] += 1
            missing = status != 'ready'
            recovering = missing or origin != 'measured'
            skipped += missing
            previous_skips = previous_skips+1 if missing else 0
            worst = max(worst, previous_skips)
            original = original+1 if not row['first_send_ns'] else 0
            original_worst = max(original_worst, original)
    if len(elapsed) != meta['expected_updates']:
        raise ValueError(f'Incomplete repeat in {folder}')
    elapsed.sort()
    return dict(repeat=folder.parent.name, arm=meta['arm'], offered=len(elapsed),
                measured=origins['measured'], weighted=origins['weighted'], cold_start=origins['zero-no-history'],
                zero_expired=origins['zero-expired'],
                replay_skipped=skipped, replay_max_consecutive_skips=worst,
                recorded_max_consecutive_unsent=original_worst,
                replay_choose_p99_us=elapsed[ceil(.99*len(elapsed))-1]/1000,
                replay_choose_max_us=elapsed[-1]/1000)


def admission(policy, created, start, roles, session, times, states, freshness_ns):
    # Ideal wake-ups at logged source notifications and the four-ms timeout.
    # No wall clock, future router markers, or application outcomes enter the decision.
    deadline = created + 4_000_000
    now = start
    while True:
        idx = bisect_right(times, now)
        vector, switch, margin = states[idx-1] if idx else (None, None, None)
        _, _, status = pico_plan(vector, roles, now, 1000, session, 'disco')
        if status == 'ready' and policy != 'disco':
            if now-oldest_probe_ns(vector) > freshness_ns:
                status = 'stale-probe'
            elif (policy == 'predictor' and switch is not None and now <= switch+margin
                  and now+max(vector['delay_ns'].values()) >= switch-margin):
                status = 'predicted-change'
        version = vector['version'] if vector else ''
        if status == 'ready' or policy == 'disco' or now >= deadline:
            return now, status, version
        now = min(times[idx], deadline) if idx < len(times) else deadline


def replay(folder, counts, gaps, freshness_ms):
    times, states = timeline(folder)
    meta = json.loads((folder/'run.json').read_text())
    with (folder/'application-access.csv').open() as stream:
        access = {int(r['message_id']): r for r in csv.DictReader(stream)}
    with (folder/'manifest.csv').open() as stream:
        offers = [r for r in csv.DictReader(stream) if r['receiver'] == '0']
    if len(offers) != meta['expected_updates'] or len(access) != len(offers):
        raise ValueError('Incomplete repeat')
    for r in offers:
        created, start = int(r['created_mono_ns']), int(r['decision_ns'])
        app = access[int(r['message_id'])]
        for policy in ('disco', 'barrier', 'predictor'):
            t, status, version = admission(policy, created, start, meta['roles'],
                                            meta['session'], times, states, freshness_ms * 1_000_000)
            c = counts[policy]
            c['offered'] += 1
            identical = (t == start and str(version) == r['pico_version']
                         and status == r['pico_status'])
            if policy == 'disco' and not identical:
                raise ValueError(f"Baseline plan mismatch at {folder}, update {r['message_id']}")
            if status != 'ready':
                c['skipped'] += 1
                c[status] += 1
            elif not identical:
                # A different send lacks a measured receiver callback, even if
                # the new plan looks identical to the plan on a nearby update.
                c['changed_send'] += 1
            elif app['status'] == 'bounded':
                gap = float(app['gap_high_ms'])
                gaps[policy].append(gap)
                c['joint'] += gap <= 1 and float(app['completion_high_ms']) <= 25
            else:
                c[app['status']] += 1


def summarize(label, counts, gaps):
    rows = []
    for policy, c in counts.items():
        values = sorted(gaps[policy])
        unknown = c['changed_send']
        # For p99 over bounded sends, either inclusion or omission of each
        # changed send falls between assigning it zero and assigning infinity.
        rank = ceil(.99*(len(values)+unknown))-1
        lo = values[rank-unknown] if rank >= unknown else (0 if unknown else None)
        hi = values[rank] if 0 <= rank < len(values) else None
        rows.append(dict(repeat=label, policy=policy, offered=c['offered'], gate_skips=c['skipped'],
                         stale_skips=c['stale-probe'], predicted_change_skips=c['predicted-change'],
                         changed_sends=unknown, confirmed_joint_min=c['joint'],
                         confirmed_joint_max=c['joint']+unknown, p99_gap_min_ms=lo, p99_gap_max_ms=hi))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--freshness-ms', type=int, default=250)
    parser.add_argument('--sender-decisions', action='store_true',
                        help='evaluate revised predictor/adaptive decisions using recorded probe arrivals')
    args = parser.parse_args()
    if args.sender_decisions:
        folders = sorted(p for arm in ('disco-predictor', 'disco-adaptive')
                         for p in args.campaign.glob('rep-*/'+arm) if (p/'manifest.csv').is_file())
        if not folders:
            parser.error('Expected archived predictor or adaptive arms')
        rows = [revised_decisions(p) for p in folders]
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open('x', newline='') as stream:
            writer = csv.DictWriter(stream, rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        return
    policies = ('disco', 'barrier', 'predictor')
    total = {p: Counter() for p in policies}
    pooled = {p: [] for p in policies}
    rows = []
    folders = sorted(args.campaign.glob('rep-*/disco'))
    if not folders:
        parser.error('Expected recorded DISCO repeats')
    for folder in folders:
        counts = {p: Counter() for p in policies}
        gaps = {p: [] for p in policies}
        replay(folder, counts, gaps, args.freshness_ms)
        rows.extend(summarize(folder.parent.name, counts, gaps))
        for p in policies:
            total[p].update(counts[p])
            pooled[p].extend(gaps[p])
    rows.extend(summarize('pooled', total, pooled))
    for row in rows:
        row.update(probe_freshness_ms=args.freshness_ms, max_wait_ms=4, app_deadline_ms=25)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
