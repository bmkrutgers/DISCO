"""Summarize all offered updates and compare the first 500 ms after each path change with the rest."""
import argparse
import csv
import json
from itertools import groupby
from pathlib import Path
from statistics import median


def records(path):
    with path.open(newline='') as stream:
        return list(csv.DictReader(stream))


def analyze_arm(arm):
    meta = json.loads((arm/'run.json').read_text())
    if meta['status'] != 'complete' or not meta['trace_verified'] or not meta['sink1_restored']:
        raise ValueError(f'Incomplete run in {arm}')
    steps = json.loads((arm/'path-changes.json').read_text())
    offers = {int(r['message_id']): r for r in records(arm/'manifest.csv') if r['receiver'] == '0'}
    updates = sorted(records(arm/'application-access.csv'), key=lambda r: int(r['message_id']))
    interval = meta['interval_ms']
    if not (meta['rounds'] == 2 and meta['burst_request_bytes'] == 20 and meta['grouped_priority_beacons']
            and not meta['continuous_probing'] and len(steps) == 7 and len(offers) == len(updates)
            and meta['warmup_updates'] * interval == len(updates) * interval == 40000):
        raise ValueError(f'Unexpected interval comparison configuration in {arm}')
    times = [int(offers[int(r['message_id'])]['created_mono_ns']) for r in updates]
    longest = max((sum(1 for _ in group) for skipped, group in groupby(updates, lambda x: x['status'] == 'skipped')
                   if skipped), default=0)
    with (arm/'observations.jsonl').open() as stream:
        reports = [json.loads(line)['published_source_ns'] for line in stream]
    result = dict(repeat=arm.parent.name, interval_ms=interval, offered=len(updates), sync_1ms=0,
                  sync_1ms_crosses_bound=0, sync_1ms_confirmed_over=0, deadline_40ms=0, joint_5ms_40ms=0,
                  completion_within_one_interval=0, joint_within_one_interval=0,
                  skipped=0, longest_skip_streak=longest, timing_unbounded=0, missing=0, near_offers=0,
                  near_joint_misses=0, other_offers=0, other_joint_misses=0, change_bracket_offers=0,
                  change_bracket_joint_misses=0, sent_with_old_reference=0, old_reference_joint_misses=0)
    for r, created in zip(updates, times):
        bounded = r['status'] == 'bounded'
        g = float(r['gap_high_ms']) if bounded else float('inf')
        d = float(r['completion_high_ms']) if bounded else float('inf')
        result['sync_1ms'] += g <= 1
        result['sync_1ms_crosses_bound'] += bounded and float(r['gap_low_ms']) <= 1 < g
        result['sync_1ms_confirmed_over'] += bounded and float(r['gap_low_ms']) > 1
        result['deadline_40ms'] += d <= 40
        result['completion_within_one_interval'] += d <= interval
        result['joint_within_one_interval'] += g <= 5 and d <= interval
        met = g <= 5 and d <= 40
        result['joint_5ms_40ms'] += met
        result['skipped'] += r['status'] == 'skipped'
        result['timing_unbounded'] += r['status'] == 'unbounded'
        result['missing'] += r['status'] == 'missing'
        latest = next((s for s in reversed(steps) if s['after_ns'] < created), None)
        ambiguous = any(s['before_ns'] <= created <= s['after_ns'] for s in steps)
        near = latest and created <= latest['after_ns'] + 500_000_000
        window = 'change_bracket' if ambiguous else 'near' if near else 'other'
        result[window+'_offers'] += 1
        result[window+'_joint_misses'] += not met
        if latest and not ambiguous:
            m = offers[int(r['message_id'])]
            if m['plan_ack_ns'] and int(m['reference_receiver']) != int(latest['expected_reference'].split('-')[1])-1:
                result['sent_with_old_reference'] += 1
                result['old_reference_joint_misses'] += not met
    result.update(median_actual_interval_ms=median(b-a for a,b in zip(times,times[1:]))/1e6,
                  median_report_interval_ms=median(b-a for a,b in zip(reports,reports[1:]))/1e6,
                  tcp_mbps=meta['cross_traffic']['achieved_mbps'],
                  detected_changes=sum(s['new_reference_ms'] is not None for s in steps))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign', type=Path)
    args = parser.parse_args()
    rows = [analyze_arm(p.parent) for p in sorted(args.campaign.glob('rep-*/*/application-access.csv'))]
    if not rows:
        parser.error('No completed application interval runs')
    with (args.campaign/'app-interval-diagnostics.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
