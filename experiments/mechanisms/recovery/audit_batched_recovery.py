"""Check withdrawal evidence, installed holds and actual batch submission times."""
import argparse
import json
from collections import Counter, defaultdict
from math import ceil
from pathlib import Path
from statistics import median

from analyze_paired_recovery import read_csv, write_csv
from compare_equal_budget_delays import steady_phase


def audit_arm(folder):
    meta = json.loads((folder/'run.json').read_text())
    age = meta['max_age_ms']*1_000_000
    roles = meta['roles']
    steps = json.loads((folder/'path-changes.json').read_text())
    offers = defaultdict(list)
    for r in read_csv(folder/'manifest.csv'):
        offers[int(r['message_id'])].append(r)
    flow = offers[1][0]['coflow_id']
    app = {int(r['message_id']):r for r in read_csv(folder/'application-access.csv')}
    qdisc = {}
    with (folder/'dequeue.log').open() as stream:
        for line in stream:
            if f' coflow={flow} ' in line:
                v = dict(t.split('=',1) for t in line.split() if '=' in t)
                qdisc[int(v['message']),int(v['receiver'])] = v
    wanted = {int(r[k]) for rs in offers.values() for r in rs[:1] if r.get('plan_origin')=='provisional'
              for k in ('provisional_first_seq','provisional_last_seq')}
    triggers, samples = {},defaultdict(dict)
    with (folder/'observations.jsonl').open() as stream:
        for line in stream:
            e = json.loads(line)
            w = e.get('withdrawal') or {}
            if 'withdrawn_source_ns' in w:
                triggers[w['version']] = w
            for s in e['samples']:
                if s['seq'] not in wanted:
                    continue
                b = s.get('opening_clock', e['clock_before'][s['sink']])
                if b and 'reply_router_ns' in s and 0<=s['tx_router_ns']-b['t4']<=age:
                    tx,rx,rr = s['tx_router_ns'],s['ingress_sink_ns'],s['reply_router_ns']
                    lo = max(0,rx-tx-b['high'])
                    hi = min(rr-tx,rx-tx-b['low'])
                    if lo<=hi:
                        samples[s['seq']][s['sink']] = (lo,hi,tx,rr)
    details, setup_times, assembly_times = [],[],[]
    counts = Counter()
    labels = dict(repeat=folder.parent.name,design=folder.name)
    for message,rows in offers.items():
        rows.sort(key=lambda r:int(r['receiver']))
        first = rows[0]
        if first['coflow_id']!=flow or len(rows)!=len(roles):
            raise ValueError('Incomplete group or mismatched flow')
        if not first['first_send_ns']:
            continue
        created,decision = int(first['created_mono_ns']),int(first['decision_ns'])
        origin = first.get('plan_origin','measured')
        actual = [int(r['planned_hold_us']) for r in rows]
        ref = int(first['reference_receiver'])
        if actual != [int(qdisc[message,i]['hold_us']) for i in range(len(rows))]:
            raise ValueError('Kernel hold differs from installed plan')
        if 'sendmmsg_calls' in first:
            counts['batches'] += 1
            counts['one_call'] += int(first['sendmmsg_calls'])==1
            if origin=='weighted' and triggers.get(int(first['pico_version']),{}).get('withdrawn_source_ns',decision+1)<=created:
                raise ValueError('Weighted forecast reused after withdrawal')
        row = app[message]
        success = row['status']=='bounded' and float(row['gap_high_ms'])<=5 and float(row['completion_high_ms'])<=40
        if origin=='provisional':
            seqs = [int(first['provisional_first_seq']),int(first['provisional_last_seq'])]
            w = triggers[int(first['withdrawn_version'])]
            groups = [samples[n] for n in seqs]
            oldest = min(s[2] for g in groups for s in g.values())
            chosen = oldest+int(first['evidence_age_ns'])
            if not (seqs==w['sequences'] and w['withdrawn_source_ns']<=chosen<=decision
                    and int(first['valid_until_ns'])<=oldest+age and roles[ref]!=w['reference']):
                raise ValueError('Invalid withdrawal, time or reference')
            for g in groups:
                if (set(g)!=set(roles) or max(s[3] for s in g.values())>chosen
                        or any(g[roles[ref]][0]<=g[r][1] for r in roles if r!=roles[ref])):
                    raise ValueError('Both complete rounds must agree before selection')
            delays = [sum(g[r][0]+g[r][1] for g in groups)//4 for r in roles]
            if actual!=[((max(delays)-x+500_000)//1_000_000)*1000 for x in delays]:
                raise ValueError('Provisional holds differ from the two probe rounds')
            counts['provisional'] += 1
            counts['provisional_joint'] += success
        after_skip = message>1 and app[message-1]['status']=='skipped'
        if origin=='provisional' or after_skip:
            details.append(dict(**labels,message=message,after_skip=after_skip,origin=origin,
                                used_reference=roles[ref],joint=success,gap_high_ms=row['gap_high_ms'],
                                completion_high_ms=row['completion_high_ms']))
        if steady_phase(created,created,steps)==35 and row['status']=='bounded' and float(row['gap_high_ms'])<=5:
            trace = qdisc[message,ref]
            assembly_times.append((int(trace['ready_ns'])-int(first['first_send_ns']))/1e6)
            setup_times.append((int(trace['ref_dequeue_ns'])-created)/1e6)
    return dict(**labels,submitted_batches=counts['batches'],one_call=counts['one_call'],
                provisional=counts['provisional'],provisional_joint=counts['provisional_joint'],
                steady_35ms_sync_offers=len(setup_times),
                median_first_send_to_batch_ready_ms=round(median(assembly_times),4),
                p95_first_send_to_batch_ready_ms=round(sorted(assembly_times)[ceil(.95*len(assembly_times))-1],4),
                median_creation_to_reference_dequeue_ms=round(median(setup_times),4)),details


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign',type=Path)
    args = parser.parse_args()
    summary,details = [],[]
    for manifest in sorted(args.campaign.glob('rep-*/*/manifest.csv')):
        row,trace = audit_arm(manifest.parent)
        summary.append(row)
        details.extend(trace)
    write_csv(args.campaign/'batch-sender-audit.csv',summary)
    if details:
        write_csv(args.campaign/'batch-recovery-offers.csv',details)
