"""Compare paired quiet and loaded path-change campaigns using all offered updates."""
import csv
import json
import math
from pathlib import Path
from statistics import median


def settings(folder):
    return json.loads((folder/'campaign.json').read_text())


def check_baseline(quiet, loaded):
    baseline = settings(quiet)
    fields = ('receivers', 'rounds_per_burst', 'probe_rounds_per_second', 'updates_per_arm',
              'repeats', 'application_interval_ms', 'condition', 'step_count_per_arm',
              'step_interval_s', 'changing_receiver', 'sink1_delay_ms', 'fixed_10ms_receiver',
              'added_forward_delay_ms', 'early_withdrawal', 'recovery_consecutive_updates',
              'source', 'hold_bucket_us', 'disco_batch_plan')
    if (baseline['status'] != 'complete' or not baseline['router_restored']
            or bool(baseline.get('batch_beacons')) != bool(loaded.get('batch_beacons'))
            or baseline.get('cross_traffic_mbps', 0) or not loaded.get('cross_traffic_mbps')
            or any(baseline[k] != loaded[k] for k in fields)):
        raise ValueError('Expected matching quiet and loaded path-change experiments')


def read_csv(path):
    with path.open(newline='') as stream:
        return list(csv.DictReader(stream))


def series(folder, arm):
    cfg = settings(folder)
    rows = [r for r in read_csv(folder/'comparison.csv') if r['arm'] == arm]
    changes = [r for r in read_csv(folder/'recovery.csv') if r['arm'] == arm]
    gaps, rates = [], []
    offered = sent = skipped = 0
    for r in rows:
        trial = folder/r['repeat']/arm
        updates = read_csv(trial/'arrival-gaps.csv')
        if len(updates) != int(r['offered']):
            raise ValueError(f'Unexpected update count in {trial}')
        gaps.extend(float(u['gap_upper_ms']) for u in updates if u['gap_upper_ms'])
        offered += len(updates)
        sent += int(r['sent'])
        skipped += int(r['skipped_no_plan'])
        if cfg.get('cross_traffic_mbps'):
            traffic = json.loads((trial/'cross-traffic.json').read_text())
            if traffic['offered_mbps'] != cfg['cross_traffic_mbps'] or traffic['achieved_mbps'] <= 0:
                raise ValueError(f'Missing measured TCP load in {trial}')
            rates.append(traffic['achieved_mbps'])
    if len(rows) != cfg['repeats'] or len(changes) != cfg['repeats'] * cfg['step_count_per_arm']:
        raise ValueError(f'Incomplete repeat or path-change count for {arm} in {folder}')
    highs = sorted(float(r['recovery_high_ms']) for r in changes if r['recovery_high_ms'])
    lows = sorted(float(r['recovery_low_ms']) for r in changes if r['recovery_low_ms'])
    within = sum(g <= 1 for g in gaps)
    row = dict(arm=arm, offered=offered, sent=sent, skipped=skipped, scored=len(gaps),
               confirmed_1ms=within, confirmed_pct=100*within/offered, changes=len(changes),
               recovered=len(highs), median_low_ms_among_recovered=median(lows) if lows else '',
               median_high_ms_among_recovered=median(highs) if highs else '',
               offered_tcp_mbps=cfg.get('cross_traffic_mbps', 0),
               measured_tcp_mbps_per_repeat=' '.join(f'{v:.3f}' for v in rates))
    return row, sorted(gaps), highs


def graph(path, curves, recovery):
    if recovery:
        maximum = max([100] + [math.ceil(v[-1]/100)*100 for _,v,_ in curves if v])
        ticks = [maximum*i/5 for i in range(6)]
        position = lambda value: value/maximum
        title = 'How soon did all 16 receivers realign after a path change?'
        axis = 'Recovery time upper bound (ms)'
        share = 'Share of all path changes recovered'
    else:
        positive = [x for _, values, _ in curves for x in values if x > 0]
        low = math.floor(math.log2(min(positive, default=1)))
        high = max(1, math.ceil(math.log2(max(positive, default=1))))
        low = min(-1, low)
        ticks = [2.0**p for p in range(low, high+1) if p == 0 or (p-low) % max(1, math.ceil((high-low)/9)) == 0]
        position = lambda value: (math.log2(max(2.0**low,value))-low)/(high-low)
        title = 'How closely did all 16 receivers receive the same update?'
        axis = 'First-to-last arrival gap upper bound (ms, log scale)'
        share = 'Share of all offered updates confirmed'
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 860 420">',
           '<rect width="860" height="420" fill="white"/><g font-family="sans-serif" fill="#203040">',
           f'<text x="70" y="32" font-size="22">{title}</text><text x="70" y="62">{share}</text>']
    for pct in range(0,101,25):
        y = 300-2.2*pct
        svg.append(f'<path d="M70 {y}h750" stroke="#dae0e5"/><text x="62" y="{y+5}" text-anchor="end">{pct}%</text>')
    for tick in ticks:
        x = 70+750*position(tick)
        svg.append(f'<text x="{x}" y="326" text-anchor="middle">{tick:g}</text>')
    if not recovery:
        x = 70+750*position(1)
        svg.append(f'<path d="M{x} 80V300" stroke="#666" stroke-dasharray="2 3"/>')
    for i,(row,values,total) in enumerate(curves):
        color = '#00775d' if row['arm']=='disco' else '#0072b2'
        dash = '' if row['offered_tcp_mbps'] else 'stroke-dasharray="6 4"'
        curve = ['M70 300']
        for n,value in enumerate(values,1):
            curve.append(f'H{70+750*position(value):.2f}V{300-220*n/total:.2f}')
        curve.append('H820')
        svg.append(f'<path d="{" ".join(curve)}" stroke="{color}" {dash} stroke-width="2.4" fill="none"/>')
        x = 76 + 193*i
        condition = 'loaded' if row['offered_tcp_mbps'] else 'quiet'
        label = 'PICO + DISCO' if row['arm']=='disco' else 'FQ'
        svg.append(f'<path d="M{x} 390h24" stroke="{color}" {dash} stroke-width="3"/>'
                   f'<text x="{x+30}" y="395" font-size="14">{label}, {condition}</text>')
    svg.append(f'<text x="445" y="359" text-anchor="middle">{axis}</text></g></svg>')
    path.write_text('\n'.join(svg), encoding='utf-8')


def compare(quiet, loaded):
    check_baseline(quiet, settings(loaded))
    rows, arrivals, recoveries = [], [], []
    for folder in (quiet, loaded):
        for arm in ('fq', 'disco'):
            row, gaps, times = series(folder, arm)
            rows.append(dict(campaign=folder.name, **row))
            arrivals.append((row,gaps,row['offered']))
            recoveries.append((row,times,row['changes']))
    with (loaded/'quiet-vs-loaded.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    graph(loaded/'quiet-vs-loaded-arrivals.svg', arrivals, False)
    graph(loaded/'quiet-vs-loaded-recovery.svg', recoveries, True)
