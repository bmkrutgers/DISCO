"""First-to-last kernel arrival bounds for repeated fixed-delay experiments."""
from collections import Counter, defaultdict
import csv
import json
from math import ceil

from mode2_metrics import distribution


def score_static(out, events, roles, arrival_interval, *, last_arrivals=False):
    updates = defaultdict(dict)
    skipped = set()
    with (out / 'manifest.csv').open() as stream:
        for row in csv.DictReader(stream):
            key = int(row['coflow_id']), int(row['message_id'])
            idx = int(row['receiver'])
            if idx in updates[key] or int(row['packet_count']) != 1:
                raise ValueError('Expected one packet per receiver per update')
            updates[key][idx] = row['pico_status'], int(row['reference_receiver'])
            if 'plan_ack_ns' in row:
                if row['pico_status'] == 'ready':
                    if not int(row['decision_ns']) <= int(row['plan_ack_ns']) <= int(row['first_send_ns']):
                        raise ValueError(f'Batch {key} started before its plan acknowledgement')
                else:
                    if row['first_send_ns'] or row['plan_ack_ns']:
                        raise ValueError(f'Unadmitted batch {key} claims a send or an ACK')
                    skipped.add(key)

    arrivals = defaultdict(dict)
    for idx, role in enumerate(roles):
        clocks = [e[k][role] for e in events for k in ('clock_before', 'clock_after')]
        with (out / f'client{idx}.csv').open() as stream:
            for row in csv.DictReader(stream):
                key = int(row['coflow_id']), int(row['message_id'])
                if key not in updates:
                    continue
                if (int(row['receiver']) != idx or row['timestamp_source'] != 'kernel_rx'
                        or int(row['packet_index']) != 0):
                    raise ValueError(f'Unexpected capture at {role}')
                stamp = int(row['client_rx_ns'])
                previous = arrivals[key].get(idx)
                if previous is None or stamp < previous[0]:
                    arrivals[key][idx] = stamp, arrival_interval(row, clocks)

    upper, delivered, expected_reference = [], 0, 0
    statuses = Counter()
    indices = set(range(len(roles)))
    with (out / 'arrival-gaps.csv').open('w', newline='') as stream:
        writer = csv.writer(stream)
        header = ['coflow_id', 'message_id', 'pico_status', 'reference', 'receivers_seen',
                  'gap_lower_ms', 'gap_upper_ms']
        writer.writerow(header + (['last_low_ns', 'last_high_ns'] if last_arrivals else []))
        for key, copies in sorted(updates.items()):
            if copies.keys() != indices or len(set(copies.values())) != 1:
                raise ValueError(f'Incomplete or inconsistent sender manifest for {key}')
            status, ref = copies[0]
            statuses[status] += 1
            expected_reference += status == 'ready' and roles[ref] == 'sink-16'
            seen = arrivals[key]
            if key in skipped and seen:
                raise ValueError(f'Receiver recorded data for unadmitted batch {key}')
            low = high = None
            if seen.keys() == indices:
                delivered += 1
                bounds = [seen[i][1] for i in range(len(roles))]
                if all(bounds):
                    pairs = [(a, b) for i, a in enumerate(bounds) for j, b in enumerate(bounds) if i != j]
                    low = max(0, max(a[0] - b[1] for a, b in pairs)) / 1e6
                    high = max(a[1] - b[0] for a, b in pairs) / 1e6
                    upper.append(high)
            row = [*key, status, roles[ref] if status == 'ready' else '', len(seen), low, high]
            if last_arrivals:
                row.extend([max(a[0] for a in bounds), max(a[1] for a in bounds)]
                           if high is not None else [None, None])
            writer.writerow(row)
    return dict(offered=len(updates), skipped_no_plan=len(skipped), sent=len(updates)-len(skipped),
                delivered=delivered, gap_upper_ms=distribution(upper),
                bounded_at_most_1ms=sum(v <= 1 for v in upper), decisions=dict(statuses),
                ready_expected_reference=expected_reference)


def summarize(folder):
    """Pool individual bounded updates and keep the coverage of each repetition visible."""
    groups = defaultdict(list)
    rows = []
    for trial in sorted(folder.glob('rep-*/*/metrics.json')):
        arm = trial.parent.name
        m = json.loads(trial.read_text())
        stats = m['gap_upper_ms']
        status = json.loads((trial.parent / 'run.json').read_text())['status']
        offered = m.get('offered', m['sent'])
        rows.append([trial.parents[1].name, arm, status, m['sent'], m['delivered'], stats['samples'],
                     stats['p50'], stats['p99'], m['bounded_at_most_1ms'], m['ready_expected_reference'],
                     offered, m.get('skipped_no_plan', 0),
                     100*m['bounded_at_most_1ms']/offered if offered else None])
        with (trial.parent / 'arrival-gaps.csv').open() as stream:
            groups[arm].extend(float(r['gap_upper_ms']) for r in csv.DictReader(stream) if r['gap_upper_ms'])
    with (folder / 'comparison.csv').open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['repeat','arm','status','sent','delivered_to_all','bounded',
                         'p50_upper_ms','p99_upper_ms','bounded_at_most_1ms','ready_sink16',
                         'offered','skipped_no_plan','confirmed_within_1ms_pct_of_offered'])
        writer.writerows(rows)
    if not groups.get('fq') or not groups.get('disco'):
        return
    maximum = max(1, ceil(max(max(v) for v in groups.values())))
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 405">',
           '<rect width="800" height="405" fill="white"/>',
           '<g font-family="sans-serif" font-size="15" fill="#182232">',
           '<text x="62" y="28" font-size="20">When did the last of 16 receivers get the update?</text>',
           '<text x="62" y="55">Share of updates with all 16 arrivals bounded (%)</text>']
    for i in range(6):
        y = 318 - 48*i
        x = 74 + 136*i
        svg.extend([f'<path d="M74 {y}h680" stroke="#d5dbe0"/>',
                    f'<text x="64" y="{y+5}" text-anchor="end">{20*i}</text>',
                    f'<text x="{x}" y="340" text-anchor="middle">{maximum*i/5:g}</text>'])
    for arm, label, color, x in [('fq', 'Linux FQ', '#0072B2', 78),
                                  ('disco', 'PICO + DISCO', '#008364', 392)]:
        values = sorted(groups[arm])
        path = ['M74 318']
        for i, value in enumerate(values, 1):
            path.append(f'H{74+680*value/maximum:.3f}V{318-240*i/len(values):.3f}')
        path.append('H754')
        svg.append(f'<path d="{" ".join(path)}" stroke="{color}" stroke-width="2.5" fill="none"/>')
        svg.append(f'<text x="{x}" y="392" fill="{color}">{label} ({len(values):,} bounded)</text>')
    svg.extend(['<text x="414" y="366" text-anchor="middle">First-to-last arrival gap, upper bound (ms)</text>',
                '</g></svg>'])
    (folder / 'arrival-gap-cdf.svg').write_text('\n'.join(svg), encoding='utf-8')
