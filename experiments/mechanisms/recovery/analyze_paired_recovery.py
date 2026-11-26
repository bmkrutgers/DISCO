"""Verify matched workloads and score all application offers after path changes."""
import argparse
import csv
import hashlib
import json
from itertools import groupby
from pathlib import Path
from statistics import median


def read_csv(path):
    with path.open(newline='') as stream:
        return list(csv.DictReader(stream))


def write_csv(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def score_arm(arm, settings):
    meta = json.loads((arm/'run.json').read_text())
    scheduled = 'per_path_offsets' in settings or settings['design'] == 'scheduled'
    if not (meta['status'] == 'complete' and meta['trace_verified'] and meta['sink1_restored']
            and meta['burst_request_bytes'] == 20 and meta['probe_reply_bytes'] == 28 and meta['rounds'] == 2
            and bool(meta.get('scheduled_probes')) == scheduled
            and meta['weighted_recovery'] == settings.get('weighted_recovery',scheduled)
            and meta.get('per_path_offsets') == settings.get('per_path_offsets')):
        raise ValueError(f'Unexpected configuration in {arm}')
    offers = [r for r in read_csv(arm/'manifest.csv') if r['receiver']=='0']
    access = read_csv(arm/'application-access.csv')
    ms = settings['interval_ms']
    if len(offers) != len(access) or len(offers) != settings['updates']:
        raise ValueError('Incomplete offers or outcomes')
    times, due, success, skipped, delivered, completion, sync1, timely = [], [], [], [], [], [], [], []
    for n,(offer,row) in enumerate(zip(offers,access),1):
        if (int(offer['message_id']) != n or int(row['message_id']) != n or row['coflow_id'] != offer['coflow_id']):
            raise ValueError('Offer and callback identity mismatch')
        t = int(offer['created_mono_ns'])
        times.append(t)
        due.append(int(offer['app_due_offset_ns']) if settings['pattern']=='jitter' else (n-1)*ms*1_000_000)
        bounded = row['status']=='bounded'
        gap = float(row['gap_high_ms']) if bounded else float('inf')
        latency = float(row['completion_high_ms']) if bounded else float('inf')
        success.append(gap <= 5 and latency <= 40)
        skipped.append(row['status']=='skipped')
        delivered.append(int(row['receivers'])==16)
        completion.append(latency)
        sync1.append(gap <= 1)
        timely.append(latency <= 40)
    assert all(a<b for a,b in zip(times,times[1:])) and all(a<b for a,b in zip(due,due[1:]))
    steps = json.loads((arm/'path-changes.json').read_text())
    labels = dict(repeat=arm.parent.name, design=settings['design'], pattern=settings['pattern'], interval_ms=ms)
    switches = []
    for k,step in enumerate(steps):
        end = steps[k+1]['before_ns'] if k+1 < len(steps) else float('inf')
        indexes = [i for i,t in enumerate(times) if step['after_ns'] < t < end]
        close = [i for i in indexes if times[i] <= step['after_ns']+500_000_000]
        # Require three successive offered updates to meet both targets. Time to
        # recovery is the first one's last callback, conservative upper bound.
        first = next((i for i in indexes if i+2 <= indexes[-1] and all(success[i:i+3])), None)
        if first is not None and times[first]+completion[first]*1e6 >= end:
            first = None
        switches.append(dict(**labels, step=k+1, new_sink1_delay_ms=step['sink1_ms'],
                       new_reference_upper_ms=step['new_reference_ms'][1] if step['new_reference_ms'] else '',
                       first_message=first+1 if first is not None else '',
                       recovery_lower_ms=round((times[first]-step['after_ns'])/1e6+float(access[first]['completion_low_ms']),3)
                       if first is not None else '',
                       recovery_upper_ms=round((times[first]-step['before_ns'])/1e6+completion[first],3)
                       if first is not None else '', first_500ms_offers=len(close),
                       first_500ms_joint_misses=sum(not success[i] for i in close)))
    next_ids = [i+1 for i in range(len(offers)-1) if skipped[i]]
    cadence = read_csv(arm/'probe-cadence.csv')
    if scheduled:
        timing=meta['scheduled_probe_timing']
        if timing['egress_count'] != len(offers)*32:
            raise ValueError('Missing scheduled dequeue evidence')
    else:
        timing={}
    # Count attempts in the measured period to exclude bootstrap and warmup.
    attempts = replies = 0
    roles=set()
    start, finish = times[0], times[0]+len(offers)*ms*1_000_000
    with (arm/'observations.jsonl').open() as stream:
        for line in stream:
            for s in json.loads(line)['samples']:
                roles.add(s['sink'])
                if start <= s['tx_router_ns'] < finish:
                    attempts+=1
                    replies+='reply_router_ns' in s
    if len(roles)!=16 or len(cadence)!=16:
        raise ValueError('Incomplete probe coverage')
    gaps = sorted((b-a)/1e6 for a,b in zip(times,times[1:]))
    return dict(**labels,offered=len(offers),sync1=sum(sync1),deadline40=sum(timely),joint=sum(success),
                skipped=sum(skipped),next_after_skip=len(next_ids),next_delivered=sum(delivered[i] for i in next_ids),
                next_joint=sum(success[i] for i in next_ids),maximum_skip_streak=max((sum(1 for _ in g)
                for s,g in groupby(skipped) if s),default=0),detected=sum(s['new_reference_ms'] is not None for s in steps),
                planned_gaps_sha256=hashlib.sha256(','.join(map(str,due)).encode()).hexdigest(),
                actual_gap_p10_ms=gaps[len(gaps)//10],actual_gap_p90_ms=gaps[len(gaps)*9//10],
                measured_probe_attempts=attempts,received_probe_replies=replies,
                probes_per_s_per_sink=attempts/(len(roles)*len(offers)*ms/1000),
                target_probe_dequeues=timing.get('egress_count',''),target_probe_replies=timing.get('replies',''),
                median_round_span_ms=timing['round_egress_span_ms']['p50'] if scheduled else '',
                weighted_sends=sum(r.get('plan_origin')=='weighted' and bool(r['plan_ack_ns']) for r in offers),
                weighted_joint_passes=sum(r.get('plan_origin')=='weighted' and ok for r,ok in zip(offers,success)),
                measured_target_plans=timing.get('used_target_table',''),target_replies_before_creation=timing.get('all_replies_before_creation',''),
                tcp_seed=meta['cross_traffic']['seed'],tcp_mbps=round(meta['cross_traffic']['achieved_mbps'],2)),switches


def analyze(folder, partial=False):
    cfg=json.loads((folder/'campaign.json').read_text())
    if not cfg.get('paired_recovery') or (not partial and (cfg['status']!='complete' or not cfg['router_restored'])):
        raise ValueError('Expected a completed paired-recovery campaign')
    arms,changes=[],[]
    for item in cfg['arms']:
        if not item['complete']:
            raise ValueError('Incomplete arm')
        arm=folder/f"rep-{item['repeat']:02d}"/item['arm']
        row,steps=score_arm(arm,cfg['probe_settings'][item['arm']])
        if len(steps)!=cfg['step_count_per_arm']:
            raise ValueError('Unexpected number of path changes')
        arms.append(row)
        changes.extend(steps)
    if not arms:
        return
    pairs={}
    for r in arms:
        key=(r['repeat'],r['pattern'],r['interval_ms'])
        trace=(r['planned_gaps_sha256'],r['tcp_seed'])
        if pairs.setdefault(key,trace)!=trace:
            raise ValueError(f'Mismatched workload {key}')
    if not partial and len(arms)!=cfg['repeats']*len(cfg['probe_settings']):
        raise ValueError('Missing campaign arms')
    write_csv(folder/'paired-recovery-arms.csv',arms)
    write_csv(folder/'paired-recovery-changes.csv',changes)
    if cfg.get('equal_probe_budget') and not partial:
        summarize_equal_budget(folder, arms, changes)
    for r in arms:
        v=[s['recovery_upper_ms'] for s in changes if all(r[k]==s[k] for k in ('repeat','pattern','interval_ms','design')) and s['recovery_upper_ms']!='']
        print(r['repeat'],r['design'],r['pattern'],r['interval_ms'],f"{r['joint']}/{r['offered']}",
              'recovery ms',median(v) if v else None,'next delivered',r['next_delivered'],r['next_after_skip'])


def summarize_equal_budget(folder, arms, changes):
    summary, contrasts = [], []
    indexed = {}
    for design in ('A','B','C','D'):
        group = [r for r in arms if r['design']==design]
        steps = [s for s in changes if s['design']==design]
        indexed[design] = {(s['repeat'],s['step']):s for s in steps}
        def total(key):
            return sum(r[key] for r in group)
        times = [s['recovery_upper_ms'] for s in steps if s['recovery_upper_ms']!='']
        n = total('offered')
        summary.append(dict(design=design, repeats=len(group), offered=n, joint=total('joint'),
                       joint_pct=100*total('joint')/n, sync1_pct=100*total('sync1')/n,
                       switches=len(steps), recovered=len(times), median_recovery_ms=median(times) if times else '',
                       skipped=total('skipped'), after_skip=total('next_after_skip'),
                       next_delivered=total('next_delivered'), next_joint=total('next_joint'),
                       longest_skip=max(r['maximum_skip_streak'] for r in group),
                       weighted_sends=total('weighted_sends'), weighted_joint=total('weighted_joint_passes'),
                       target_probe_dequeues=total('target_probe_dequeues'),target_probe_replies=total('target_probe_replies'),
                       probes_per_s_per_sink=total('measured_probe_attempts')/(n*0.04*16)))
    for treatment,control in [('D','B'),('D','C'),('C','A'),('B','A')]:
        treated,baseline = indexed[treatment],indexed[control]
        if treated.keys()!=baseline.keys():
            raise ValueError('Missing matched switches')
        diffs = []
        faster = slower = overlap = 0
        for key in treated:
            t,c = treated[key],baseline[key]
            if '' in (t['recovery_upper_ms'],c['recovery_upper_ms']):
                continue
            diffs.append(t['recovery_upper_ms']-c['recovery_upper_ms'])
            if t['recovery_upper_ms'] < c['recovery_lower_ms']:
                faster+=1
            elif c['recovery_upper_ms'] < t['recovery_lower_ms']:
                slower+=1
            else:
                overlap+=1
        contrasts.append(dict(treatment=treatment,control=control,compared=len(diffs),matched_switches=len(treated),
                         median_paired_difference_ms=median(diffs) if diffs else '',
                         faster=faster,slower=slower,overlapping_bounds=overlap))
    write_csv(folder/'equal-budget-summary.csv',summary)
    write_csv(folder/'equal-budget-contrasts.csv',contrasts)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign',type=Path)
    parser.add_argument('--partial',action='store_true')
    args=parser.parse_args()
    analyze(args.campaign,args.partial)
