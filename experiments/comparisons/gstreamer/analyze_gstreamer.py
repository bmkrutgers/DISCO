"""Verify a completed GStreamer comparison and pool scores over all offered updates."""
import argparse
from bisect import bisect_right
from collections import Counter
import json
from pathlib import Path
from statistics import median

from analyze_paired_recovery import read_csv, write_csv
from run_gstreamer import summarize


DESIGNS = ('D', 'gst-default', 'gst-calibrated')
SCORES = ('sync1', 'sync2', 'sync5', 'deadline40', 'joint1', 'joint2', 'joint5')


def analyze(folder):
    campaign = json.loads((folder/'campaign.json').read_text())
    if campaign['status'] != 'complete' or not campaign['router_restored']:
        raise ValueError('The campaign and router cleanup must finish before pooling results')
    calibration = json.loads((folder/'calibration.json').read_text())
    winner = max(calibration['candidates'], key=lambda r: (r['joint5'], r['joint2'], -r['latency_ms']))
    if winner['latency_ms'] != calibration['selected_ms']:
        raise ValueError('Calibration selection does not match the recorded scores')
    arms = read_csv(folder/'comparison.csv')
    expected = {(rep, name) for rep in range(1, campaign['repeats']+1) for name in DESIGNS}
    if len(arms) != len(expected) or {(int(r['repeat']),r['arm']) for r in arms} != expected:
        raise ValueError('Missing or repeated comparison arm')

    totals = {name: Counter() for name in DESIGNS}
    latencies = {name: [] for name in DESIGNS}
    traces = {}
    repeats = []
    for saved in arms:
        rep, name = int(saved['repeat']), saved['arm']
        arm = folder/f'rep-{rep:02d}-{name}'
        meta = json.loads((arm/'run.json').read_text())
        roles = campaign['roles']
        if meta['roles'] != roles:
            raise ValueError(f'Receiver membership differs in {arm}')
        if name == 'D':
            if not (meta['trace_verified'] and meta['per_path_offsets'] and meta['weighted_recovery']
                    and meta['scheduled_probes'] and meta['rounds'] == 2 and meta['burst_request_bytes'] == 20
                    and meta['status'] == 'complete' and meta['sink1_restored']):
                raise ValueError(f'D configuration or trace mismatch in {arm}')
            seeds = meta['app_jitter_seed'], meta['cross_traffic']['seed']
        else:
            target = calibration['selected_ms'] if name == 'gst-calibrated' else None
            if meta['latency_ms'] != target or any(
                    meta['endpoints'][r]['latency_ms'] != (campaign['preflight'][r]['default_latency_ms']
                                                          if target is None else target) for r in roles):
                raise ValueError(f'Unexpected GStreamer buffer in {arm}')
            seeds = meta['app_seed'], meta['cross_seed']
        if seeds != (73000+rep, 41+rep):
            raise ValueError(f'Unexpected application or traffic seed in {arm}')

        steps = json.loads((arm/'path-changes.json').read_text())
        expected_changes = (campaign['updates']*40-2000)//5000
        if [s['sink1_ms'] for s in steps] != [35 if n%2 == 0 else 0 for n in range(expected_changes)]:
            raise ValueError(f'Unexpected path changes in {arm}')
        ends = [s['after_ns'] for s in steps]
        offers = [r for r in read_csv(arm/'manifest.csv') if r['receiver']=='0']
        rows = read_csv(arm/'application-access.csv')
        schedule = [int(r['app_due_offset_ns']) for r in offers]
        if traces.setdefault(rep, schedule) != schedule or len(offers) != len(rows) or len(rows) != campaign['updates']:
            raise ValueError(f'Offer count or schedule mismatch in {arm}')
        counts = summarize(arm, len(roles))
        for key, value in counts.items():
            if key in saved and float(saved[key]) != value:
                raise ValueError(f'{key} differs from the saved score in {arm}')
        tcp = counts.pop('achieved_tcp_mbps')
        counts.update(post_change_offered=0, post_change_joint5=0, uncertain_1ms=0, over_1ms=0)
        elapsed = []
        for i, (offer, row) in enumerate(zip(offers, rows), 1):
            if offer['coflow_id'] != row['coflow_id'] or offer['message_id'] != row['message_id'] or int(row['message_id']) != i:
                raise ValueError(f'Unexpected update identity in {arm} at offer {i}')
            created = int(offer['created_mono_ns'])
            previous = bisect_right(ends, created)-1
            close = previous >= 0 and 0 < created-ends[previous] <= 500_000_000
            counts['post_change_offered'] += close
            if row['status'] == 'bounded':
                low, high, completion = map(float, (row['gap_low_ms'],row['gap_high_ms'],row['completion_high_ms']))
                counts['uncertain_1ms'] += low <= 1 < high
                counts['over_1ms'] += low > 1
                counts['post_change_joint5'] += close and high <= 5 and completion <= 40
                elapsed.append(completion)
        totals[name].update(counts)
        latencies[name].extend(elapsed)
        repeats.append(dict(repeat=rep, design=name, **counts, achieved_tcp_mbps=tcp,
                            median_completion_upper_ms=round(median(elapsed),3) if elapsed else ''))
    summary = []
    for name in DESIGNS:
        counts = totals[name]
        pct = {k+'_pct': round(100*counts[k]/counts['offered'],3) for k in SCORES}
        summary.append(dict(design=name, repeats=campaign['repeats'], **counts, **pct,
                            median_completion_upper_ms=round(median(latencies[name]),3) if latencies[name] else ''))
    write_csv(folder/'gstreamer-repeats.csv', repeats)
    write_csv(folder/'gstreamer-summary.csv', summary)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign', type=Path)
    print(json.dumps(analyze(parser.parse_args().campaign), indent=2))
