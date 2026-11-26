"""Score 16-receiver recovery on the source monotonic clock."""
from collections import Counter
import csv
import json


def score_steps(out, markers, events, arm):
    with (out/'manifest.csv').open() as f:
        offers = {int(r['message_id']): int(r['decision_ns'])
                  for r in csv.DictReader(f) if r['receiver'] == '0'}
    with (out/'arrival-gaps.csv').open() as f:
        rows = list(csv.DictReader(f))
    if [int(r['message_id']) for r in rows] != list(range(1, len(offers) + 1)):
        raise ValueError('Expected consecutive offered update IDs')
    if not markers or not min(offers.values()) < markers[0]['before_ns'] or not markers[-1]['after_ns'] < max(offers.values()):
        raise ValueError('Changes must occur during the offered traffic')
    summaries = []
    for i, marker in enumerate(markers):
        lo, hi = marker['before_ns'], marker['after_ns']
        end = markers[i+1]['before_ns'] if i+1 < len(markers) else None
        if lo > hi or (end is not None and hi >= end):
            raise ValueError('Overlapping or inverted path-change brackets')
        def in_window(t):
            return t > hi and (end is None or t < end)
        summary = dict(marker, offered_in_change_bracket=sum(lo <= t <= hi for t in offers.values()),
                       recovery_low_ms=None, recovery_high_ms=None, first_recovered_update=None,
                       unconfirmed_before_recovery=None, withdrawal_ms=None, new_reference_ms=None)
        target = marker['expected_reference']
        old = 'sink-16' if target == 'sink-1' else 'sink-1'
        def interval(t):
            return [(t-hi)/1e6, (t-lo)/1e6]
        for event in events:
            withdrawal = event.get('withdrawal') or {}
            w = withdrawal.get('withdrawn_source_ns')
            if (w is not None and lo <= w and (end is None or w < end)
                    and withdrawal['reference'] == old and withdrawal['sink'] == target
                    and summary['withdrawal_ms'] is None):
                summary['withdrawal_ms'] = interval(w)
            v = event.get('forecast')
            t = event['published_source_ns']
            if v and v['reference'] == target and in_window(t) and t <= v['expires_router_ns'] and summary['new_reference_ms'] is None:
                summary['new_reference_ms'] = interval(t)
        counts = Counter()
        streak = []
        for row in rows:
            msg = int(row['message_id'])
            if not in_window(offers[msg]):
                continue
            seen = int(row['receivers_seen'])
            if arm == 'disco' and row['pico_status'] != 'ready':
                outcome = 'skipped'
            elif seen != 16:
                outcome = 'missing_copy'
            elif not row['gap_upper_ms']:
                outcome = 'unbounded'
            elif float(row['gap_upper_ms']) <= 1:
                outcome = 'within'
            elif float(row['gap_lower_ms']) > 1:
                outcome = 'over'
            else:
                outcome = 'straddles_1ms'
            counts[outcome] += 1
            if summary['first_recovered_update'] is not None:
                continue
            if outcome == 'within' and (end is None or int(row['last_high_ns']) < end):
                streak.append(row)
                if len(streak) == 10:
                    first = streak[0]
                    summary.update(first_recovered_update=int(first['message_id']),
                                   recovery_low_ms=(int(first['last_low_ns'])-hi)/1e6,
                                   recovery_high_ms=(int(first['last_high_ns'])-lo)/1e6,
                                   unconfirmed_before_recovery=sum(counts.values())-counts['within'])
            else:
                streak.clear()
        summary.update(offered_after=sum(counts.values()), **{k:counts[k] for k in
                       ('within','over','straddles_1ms','skipped','missing_copy','unbounded')})
        summaries.append(summary)
    (out/'path-changes.json').write_text(json.dumps(summaries, indent=2) + '\n')
    return summaries


def summarize_steps(folder):
    rows = []
    for p in sorted(folder.glob('rep-*/*/path-changes.json')):
        for step in json.loads(p.read_text()):
            rows.append(dict(repeat=p.parents[1].name, arm=p.parent.name, **step))
    if not rows:
        return
    with (folder/'recovery.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    # Count every scheduled change in the denominator, including unrecovered ones.
    maximum = max([1] + [r['recovery_high_ms'] for r in rows if r['recovery_high_ms'] is not None])
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 350">',
           '<rect width="760" height="350" fill="white"/><g font-family="sans-serif" font-size="14">',
           '<text x="60" y="28" font-size="20">How soon did all 16 receivers realign?</text>',
           '<text x="60" y="53">Changes with sustained recovery by this time (%)</text>']
    for i in range(6):
        y = 255-36*i
        svg += [f'<path d="M65 {y}h650" stroke="#ddd"/>',
                f'<text x="58" y="{y+4}" text-anchor="end">{20*i}</text>',
                f'<text x="{65+130*i}" y="278" text-anchor="middle">{maximum*i/5:.0f}</text>']
    for arm,color,x in [('disco','#008364',72),('fq','#0072B2',395)]:
        group = [r for r in rows if r['arm']==arm]
        if group:
            times = sorted(r['recovery_high_ms'] for r in group if r['recovery_high_ms'] is not None)
            curve = 'M65 255' + ''.join(f'H{65+650*t/maximum:.2f}V{255-180*i/len(group):.2f}' for i,t in enumerate(times,1)) + 'H715'
            label = 'PICO + DISCO' if arm=='disco' else 'Linux FQ'
            svg += [f'<path d="{curve}" fill="none" stroke="{color}" stroke-width="2.5"/>',
                    f'<text x="{x}" y="336" fill="{color}">{label}: {len(times)}/{len(group)} changes recovered</text>']
    svg.append('<text x="390" y="306" text-anchor="middle">Recovery time upper bound (ms)</text></g></svg>')
    (folder/'recovery-cdf.svg').write_text('\n'.join(svg))
