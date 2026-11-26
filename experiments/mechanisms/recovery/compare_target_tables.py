"""Verify update IDs and forecast ages for two matched equal-budget campaigns."""
import argparse
import json
from collections import Counter
from pathlib import Path
from statistics import median

from analyze_paired_recovery import read_csv, write_csv


def timing(arm, revised):
    offers = [r for r in read_csv(arm/'manifest.csv') if r['receiver']=='0']
    ticks = read_csv(arm/'scheduled-probes-by-update.csv')
    sources, withdrawn = {}, {}
    with (arm/'observations.jsonl').open() as stream:
        for line in stream:
            e = json.loads(line)
            v = e['forecast']
            if v:
                sources[v['version']] = (e['target_coflow'], e['target_message'], e['published_source_ns'],
                                         v['expires_router_ns'], v['decision_router_ns']-max(v['probe_age_ns'].values()))
            w = e.get('withdrawal') or {}
            if 'withdrawn_source_ns' in w:
                withdrawn[w['version']] = w['withdrawn_source_ns']
    counts = Counter()
    ages, choose_times, ack_times = [], [], []
    for offer,tick in zip(offers,ticks):
        key = int(offer['coflow_id']),int(offer['message_id'])
        if key != (int(tick['coflow']),int(tick['message'])):
            raise ValueError(f'Target identity mismatch in {arm}')
        if not offer['first_send_ns']:
            counts['skips'] += 1
            continue
        origin = tick['plan_origin']
        if origin in ('measured','weighted'):
            version = int(offer['pico_version'])
            flow, message, published, expires, oldest = sources[version]
            decision = int(offer['decision_ns'])
            if published > decision:
                raise ValueError(f'Unpublished plan at {key}')
            exact = origin=='measured' and key==(flow,message)
            if exact != bool(int(tick['used_target_table'])):
                raise ValueError(f'Target usage mismatch at {key}')
            counts['exact'] += exact
            if origin=='measured' and withdrawn.get(version, float('inf')) <= int(offer['created_mono_ns']):
                raise ValueError(f'Previously withdrawn table used at {key}')
            if origin=='weighted':
                if revised and not (int(offer['valid_until_ns'])<=expires and offer['evidence_age_ns']):
                    raise ValueError(f'Unchecked forecast expiry or age at {key}')
                ages.append((decision-oldest)/1e6)
                choose_times.append(float(offer['plan_elapsed_ns'])/1e6)
                ack_times.append((int(offer['plan_ack_ns'])-int(offer['created_mono_ns']))/1e6)
        elif origin=='provisional':
            version = int(offer['withdrawn_version'])
            if (withdrawn.get(version,float('inf'))>int(offer['decision_ns'])
                    or int(offer['provisional_last_seq'])!=int(offer['provisional_first_seq'])+1
                    or not offer['evidence_age_ns']):
                raise ValueError(f'Invalid provisional evidence at {key}')
        elif not origin.startswith('zero-') and origin!='cold-start':
            raise ValueError(f'Unexpected send origin {origin}')
        counts[origin] += 1
    if len(ticks)!=len(offers):
        raise ValueError(f'Incomplete target log in {arm}')
    return dict(target_used=counts['exact'], weighted=counts['weighted'], provisional=counts['provisional'],
                zero_fallbacks=sum(n for k,n in counts.items() if k.startswith('zero-') or k=='cold-start'),
                replies_before_creation=sum(int(r['all_replies_before_creation']) for r in ticks),
                median_publication_lead_ms=round(median(float(r['publication_lead_ms']) for r in ticks),3),
                max_weighted_evidence_age_ms=round(max(ages),3) if ages else '',
                max_weighted_decision_ms=round(max(choose_times),3) if choose_times else '',
                max_weighted_install_ms=round(max(ack_times),3) if ack_times else '')


def compare(old, new, output):
    rows, workloads = [], []
    for p in (old,new):
        cfg = json.loads((p/'campaign.json').read_text())
        if not (cfg['status']=='complete' and cfg['router_restored'] and cfg['equal_probe_budget']):
            raise ValueError(f'Incomplete equal-budget campaign {p}')
        workload = {}
        for arm in read_csv(p/'paired-recovery-arms.csv'):
            key = arm['repeat'],arm['design']
            workload[key] = (cfg['added_forward_delay_ms'],cfg['sink1_delay_ms'],arm['planned_gaps_sha256'],
                             arm['tcp_seed'],arm['target_probe_dequeues'])
            extra = timing(p/key[0]/key[1],p==new)
            rows.append(dict(campaign=p.name,repeat=key[0],design=key[1],**{k:arm[k] for k in
                             ('offered','joint','skipped','next_after_skip','next_delivered','next_joint',
                              'target_probe_dequeues','target_probe_replies')},**extra))
        workloads.append(workload)
    if workloads[0]!=workloads[1]:
        raise ValueError('Campaign workloads or probe budgets differ')
    write_csv(output,rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('old','new','output'):
        parser.add_argument(name,type=Path)
    args = parser.parse_args()
    compare(args.old,args.new,args.output)
