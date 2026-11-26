"""Compare receiver application access against a common alignment and completion budget."""
from collections import Counter, defaultdict
from bisect import bisect_left
import csv
import json
from math import ceil
from statistics import median


def score_post_change(out, window=10):
    """Score the first application offers definitely after each router change."""
    markers = json.loads((out/'path-changes.json').read_text())
    with (out/'manifest.csv').open() as stream:
        created = {(r['coflow_id'], r['message_id']):int(r['created_mono_ns'])
                   for r in csv.DictReader(stream) if r['receiver']=='0'}
    with (out/'application-access.csv').open() as stream:
        updates = sorted((created[r['coflow_id'], r['message_id']], r)
                         for r in csv.DictReader(stream))
    with (out/'post-change-access.csv').open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(('step','offered','confirmed_within_1ms','confirmed_over_1ms',
                         'uncertain_or_undelivered','joint_confirmed','second_offer_status',
                         'second_offer_gap_high_ms','second_offer_joint_confirmed'))
        for i,step in enumerate(markers):
            end = markers[i+1]['before_ns'] if i+1 < len(markers) else float('inf')
            rows = [r for t,r in updates if step['after_ns'] < t < end][:window]
            within = sum(r['status']=='bounded' and float(r['gap_high_ms'])<=1 for r in rows)
            over = sum(r['status']=='bounded' and float(r['gap_low_ms'])>1 for r in rows)
            second = rows[1] if len(rows) >= 2 else {}
            writer.writerow((step['step'],len(rows),within,over,len(rows)-within-over,
                             sum(int(r['joint_confirmed']) for r in rows), second.get('status'),
                             second.get('gap_high_ms'), second.get('joint_confirmed')))


def map_access_clock(clocks, interval):
    # Keep adjacent calibration samples together so that a missing exchange creates a gap.
    pairs = [(a, b) for a, b in zip(clocks, clocks[1:]) if a and b and a['t3'] <= b['t2']]
    if any(a['t3'] > c['t3'] or b['t2'] > d['t2']
           for (a, b), (c, d) in zip(pairs, pairs[1:])):
        return lambda row: interval(row, clocks)
    ends = [b['t2'] for a, b in pairs]

    def mapped(row):
        if not row['rx_mono_low_ns'] or not row['rx_mono_high_ns']:
            return None
        i = bisect_left(ends, int(row['rx_mono_high_ns']))
        return interval(row, pairs[i]) if i < len(pairs) else None
    return mapped


def score_access(out, roles, events, interval, budget_ms, *, first_access=None, output=None):
    offers = {}
    with (out/'manifest.csv').open() as stream:
        for r in csv.DictReader(stream):
            if r['receiver'] == '0':
                key = (int(r['coflow_id']), int(r['message_id']))
                offers[key] = (int(r['created_mono_ns']), int(r['release_source_ns']),
                               'plan_ack_ns' in r and not r['plan_ack_ns'])
    observations = defaultdict(dict)
    fallback = set()
    for i,role in enumerate(roles):
        clocks = [event[k][role] for event in events for k in ('clock_before','clock_after')]
        mapped = map_access_clock(clocks, interval)
        with (out/f'client{i}.csv').open() as stream:
            for r in csv.DictReader(stream):
                key = (int(r['coflow_id']), int(r['message_id']))
                if key not in offers:
                    continue
                if int(r['receiver']) != i or int(r['packet_index']) != 0:
                    raise ValueError('Unexpected application packet identity')
                stamp, target = int(r['app_access_mono_ns']), int(r['target_sink_ns'])
                if stamp < target or stamp <= 0 or offers[key][2]:
                    raise ValueError('Invalid application access timestamp or skipped update delivery')
                if offers[key][1] and not target:
                    fallback.add(key)
                point = dict(rx_mono_low_ns=str(stamp), rx_mono_high_ns=str(stamp))
                if first_access and first_access[0] in (role, '*'):
                    if first_access[1] == 'kernel':
                        if r['timestamp_source'] != 'kernel_rx':
                            raise ValueError('Kernel visibility replay requires kernel RX timestamps')
                        stamp, point = int(r['client_rx_ns']), r
                    elif first_access[1] == 'socket':
                        visible = int(r['payload_visible_mono_ns'])
                        if not 0 < visible <= stamp:
                            raise ValueError('Payload visibility must precede or equal release callback')
                        stamp = visible
                        point = dict(rx_mono_low_ns=str(stamp), rx_mono_high_ns=str(stamp))
                    else:
                        raise ValueError('Unknown sink visibility measurement')
                old = observations[key].get(i)
                if old is None or stamp < old[0]:
                    observations[key][i] = stamp, mapped(point)
    scored = 0
    with (output or out/'application-access.csv').open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(('coflow_id','message_id','receivers','status','gap_low_ms','gap_high_ms',
                         'completion_low_ms','completion_high_ms','joint_confirmed','clock_fallback'))
        for key,(created,release,skipped) in offers.items():
            seen = observations[key]
            bounds = [sample[1] for sample in seen.values() if sample[1] is not None]
            if len(bounds) != len(roles):
                status = 'skipped' if skipped else 'missing' if len(seen)<len(roles) else 'unbounded'
                writer.writerow((*key,len(seen),status,'','','','',0,int(key in fallback)))
                continue
            pairs = [(a,b) for i,a in enumerate(bounds) for j,b in enumerate(bounds) if i!=j]
            gap_lo = max(0,max(a[0]-b[1] for a,b in pairs))/1e6
            gap_hi = max(a[1]-b[0] for a,b in pairs)/1e6
            last_lo = (max(a[0] for a in bounds)-created)/1e6
            last_hi = (max(a[1] for a in bounds)-created)/1e6
            joint = gap_hi <= 1 and last_hi <= budget_ms
            writer.writerow((*key,len(seen),'bounded',gap_lo,gap_hi,last_lo,last_hi,int(joint),int(key in fallback)))
            scored += 1
    return scored


def deadline_counts(rows):
    counts = Counter()
    for row in rows:
        counts['offered'] += 1
        if row['status'] != 'bounded':
            continue
        counts['bounded'] += 1
        aligned = float(row['gap_high_ms']) <= 1
        counts['aligned'] += aligned
        for deadline in (15, 25):
            timely = float(row['completion_high_ms']) <= deadline
            counts[f'timely_{deadline}ms'] += timely
            counts[f'joint_{deadline}ms'] += aligned and timely
    return counts


def deadline_row(counts, **labels):
    fields = ('aligned', 'timely_15ms', 'joint_15ms', 'timely_25ms', 'joint_25ms')
    return dict(**labels, offered=counts['offered'], bounded=counts['bounded'],
                **{f:counts[f] for f in fields},
                **{f+'_pct':round(100*counts[f]/counts['offered'], 3) for f in fields})


def summarize_access(folder):
    cfg = json.loads((folder/'campaign.json').read_text())
    samples = defaultdict(list)
    longest = defaultdict(Counter)
    for path in sorted(folder.glob('rep-*/*/application-access.csv')):
        with path.open() as stream:
            rows = sorted(csv.DictReader(stream), key=lambda r:(r['coflow_id'], int(r['message_id'])))
            arm = path.parent.name
            samples[arm].extend(rows)
            streak = Counter()
            previous = None
            for row in rows:
                flow, msg = row['coflow_id'], int(row['message_id'])
                if previous != (flow, msg-1):
                    streak.clear()
                previous = flow, msg
                misses = dict(max_consecutive_skipped=row['status']=='skipped',
                              max_consecutive_undelivered=row['status'] in ('skipped','missing'),
                              max_consecutive_confirmed_over_1ms=row['status']=='bounded' and float(row['gap_low_ms'])>1)
                for metric, miss in misses.items():
                    streak[metric] = streak[metric]+1 if miss else 0
                    longest[arm][metric] = max(longest[arm][metric], streak[metric])
    if cfg.get('baseline') == 'adaptive CloudEx-style receiver release':
        comparisons = []
        for arm, rows in samples.items():
            comparisons.append(deadline_row(deadline_counts(rows), arm=arm, access='honest_callback'))
            observed = Counter()
            for path in sorted(folder.glob(f'rep-*/{arm}/sink-1-access.csv')):
                with path.open() as stream:
                    observed.update(deadline_counts(csv.DictReader(stream)))
            if observed:
                comparisons.append(deadline_row(observed, arm=arm, access='sink-1_socket'))
        with (folder/'access-15-25ms.csv').open('w', newline='') as stream:
            writer = csv.DictWriter(stream, comparisons[0].keys())
            writer.writeheader()
            writer.writerows(comparisons)
    if cfg.get('scheduled_probes') or cfg.get('compare_burst_sizes') or cfg.get('compare_burst_rounds') or cfg.get('compare_app_intervals'):
        comparison = 'burst-size-access.csv' if cfg.get('compare_burst_sizes') else 'scheduled-access.csv'
        if cfg.get('compare_burst_rounds'):
            comparison = 'burst-rounds-access.csv'
        if cfg.get('compare_app_intervals'):
            comparison = 'app-interval-access.csv'
        with (folder/comparison).open('w', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(('repeat','arm','access','offered','bounded','sync_1ms','sync_5ms',
                             'deadline_30ms','deadline_40ms','joint_5ms_30ms','joint_5ms_40ms'))
            for point, filename in [('honest_callback','application-access.csv'),('sink-1_socket','sink-1-access.csv')]:
                for path in sorted(folder.glob('rep-*/*/'+filename)):
                    with path.open() as source:
                        rows = list(csv.DictReader(source))
                    bounds = [(float(r['gap_high_ms']),float(r['completion_high_ms']))
                              for r in rows if r['status']=='bounded']
                    writer.writerow((path.parent.parent.name,path.parent.name,point,len(rows),len(bounds),
                                     sum(g<=1 for g,t in bounds),sum(g<=5 for g,t in bounds),
                                     sum(t<=30 for g,t in bounds),sum(t<=40 for g,t in bounds),
                                     sum(g<=5 and t<=30 for g,t in bounds),sum(g<=5 and t<=40 for g,t in bounds)))
    report = []
    for arm,rows in samples.items():
        counted = Counter(r['status'] for r in rows)
        bounded = [r for r in rows if r['status']=='bounded']
        gaps = sorted(float(r['gap_high_ms']) for r in bounded)
        latency = sorted(float(r['completion_high_ms']) for r in bounded)
        joint = sum(int(r['joint_confirmed']) for r in rows)
        report.append(dict(arm=arm, offered=len(rows), bounded=len(bounded), skipped=counted['skipped'],
                           missing=counted['missing'], unbounded=counted['unbounded'],
                           fallback_updates=sum(int(r['clock_fallback']) for r in rows),
                           aligned=sum(g<=1 for g in gaps),
                           aligned_pct=100*sum(g<=1 for g in gaps)/len(rows),
                           gap_p99_upper_ms=gaps[ceil(.99*len(gaps))-1] if gaps else '',
                           within_budget=sum(t<=cfg['completion_budget_ms'] for t in latency),
                           within_budget_pct=100*sum(t<=cfg['completion_budget_ms'] for t in latency)/len(rows),
                           joint_confirmed=joint, joint_pct=100*joint/len(rows), **longest[arm],
                           completion_p50_upper_ms=median(latency) if latency else '',
                           completion_p95_upper_ms=latency[ceil(.95*len(latency))-1] if latency else ''))
    with (folder/'access-comparison.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream,report[0].keys())
        writer.writeheader()
        writer.writerows(report)
    sync_threshold = 5 if cfg.get('equal_probe_budget') else 1
    deadline = cfg['scoring_deadline_ms'] if cfg.get('equal_probe_budget') else cfg['completion_budget_ms']
    for field,axis,threshold in [('gap_high_ms','First-to-last application access upper bound (ms)',sync_threshold),
                                 ('completion_high_ms','Creation to last application access upper bound (ms)',deadline)]:
        height = 400 if len(samples)>3 else 370
        lines = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 {height}">',
                 f'<rect width="760" height="{height}" fill="white"/><g font-family="sans-serif">',
                 '<text x="68" y="35">Percentage of all offered updates confirmed at or below each time</text>']
        series = {arm:sorted(float(r[field]) for r in rows if r[field]) for arm,rows in samples.items()}
        maximum = max(threshold*1.1, max((max(v) for v in series.values() if v), default=1))
        for k in range(6):
            y=265-40*k
            lines.append(f'<path d="M70 {y}h650" stroke="#ddd"/><text x="25" y="{y+4}">{20*k}%</text>'
                         f'<text x="{70+130*k}" y="287" text-anchor="middle">{maximum*k/5:.1f}</text>')
        pos = 70+650*threshold/maximum
        lines.append(f'<path d="M{pos} 60 V265" stroke="#555" stroke-dasharray="3 3"/>')
        for i,(arm,values) in enumerate(series.items()):
            continuous = arm.endswith('-continuous')
            policy = arm[:-len('-continuous')] if continuous else arm
            styles = {'disco': ('PICO + DISCO','#00795c'),
                           'disco-burst-20': ('DISCO 20 B request','#00795c'),
                           'disco-burst-28': ('DISCO 28 B request','#0072b2'),
                           'disco-rounds-2': ('2 rounds','#00795c'),
                           'disco-rounds-3': ('3 rounds','#0072b2'),
                           'disco-rounds-4': ('4 rounds','#a64f00'),
                           'disco-app-20ms': ('20 ms','#00795c'),
                           'disco-app-40ms': ('40 ms','#0072b2'),
                           'disco-app-80ms': ('80 ms','#a64f00'),
                           'cloudex': ('Adaptive hold-and-release','#0072b2'),
                           'disco-adaptive': ('DISCO adaptive probes','#995080'),
                           'hold-release': ('Receiver hold-and-release','#0072b2'),
                           'disco-barrier': ('DISCO + barrier','#0072b2'),
                           'disco-predictor': ('DISCO + predictor','#a64f00')}
            if cfg.get('paired_recovery'):
                setting = cfg['probe_settings'][arm]
                label = setting['label']
                if cfg.get('equal_probe_budget'):
                    color = {'A':'#44546a', 'B':'#0072b2', 'C':'#a64f00', 'D':'#00795c'}[setting['design']]
                else:
                    color = '#00795c' if setting['design']=='scheduled' else '#0072b2'
            else:
                label,color = styles[policy]
            if arm in cfg.get('probe_settings', {}):
                label = cfg['probe_settings'][arm]['label']
            elif len(cfg.get('probe_modes', [])) > 1:
                label += ' (continuous)' if continuous else ' (burst)'
            dash = ' stroke-dasharray="6 3"' if continuous and len(cfg.get('probe_modes', [])) > 1 else ''
            x = 40 + (i%3)*242
            y = 350 + (i//3)*24
            path = 'M70 265'+''.join(f'H{70+650*x/maximum:.2f}V{265-200*n/len(samples[arm]):.2f}'
                                       for n,x in enumerate(values,1))+'H720'
            lines.append(f'<path d="{path}" stroke="{color}" stroke-width="2" fill="none"{dash}/>'
                         f'<path d="M{x-28} {y-4}h22" stroke="{color}" stroke-width="2"{dash}/>'
                         f'<text x="{x}" y="{y}" fill="{color}">{label}</text>')
        lines.append(f'<text x="395" y="317" text-anchor="middle">{axis}</text></g></svg>')
        (folder/f'access-{field}-cdf.svg').write_text('\n'.join(lines))
