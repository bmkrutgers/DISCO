"""Join scheduled PICO reports, sender qdisc timestamps and measured updates."""
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path

from mode2_metrics import distribution


def score(folder, roles):
    with (folder/'manifest.csv').open() as stream:
        offers = {(int(r['coflow_id']),int(r['message_id'])):r for r in csv.DictReader(stream)
                  if r['receiver']=='0'}
    trace = defaultdict(dict)
    compact_trace = {}
    with (folder/'dequeue.log').open() as stream:
        for line in stream:
            if ' scheduled_probe=' not in line:
                continue
            f = dict(t.split('=',1) for t in line.split() if '=' in t)
            key = int(f['coflow_id']),int(f['message'])
            if key == (0,0):
                ident = int(f['scheduled_probe']),int(f['receiver'])
                if ident in compact_trace:
                    raise ValueError('Repeated compact sequence and sink slot')
                compact_trace[ident] = int(f['probe_ns'])
            if key in offers:
                ident = int(f['scheduled_probe']),int(f['receiver'])
                if ident in trace[key]:
                    raise ValueError(f'Duplicate scheduled dequeue for {key}, {ident}')
                trace[key][ident] = int(f['probe_ns'])
    reports, withdrawals = {}, {}
    with (folder/'observations.jsonl').open() as stream:
        for line in stream:
            e = json.loads(line)
            w = e.get('withdrawal') or {}
            if 'withdrawn_source_ns' in w:
                withdrawals[w['version']] = w['withdrawn_source_ns']
            key = e['target_coflow'],e['target_message']
            if key in offers:
                if key in reports:
                    raise ValueError(f'Duplicate target report {key}')
                reports[key] = e
    if reports.keys() != offers.keys():
        raise ValueError('Measured reports do not cover all offered updates')
    columns = ('coflow','message','egress_count','replies','usable_samples','all_replies_before_tick',
               'all_replies_before_creation','target_table_ready_before_tick','target_table_ready_before_creation',
               'used_target_table','plan_origin','sent','reply_lead_ms','publication_lead_ms')
    rows, launch_spans, pair_gaps, local_queue = [], [], [], []
    role_slot = {role:i for i,role in enumerate(roles)}
    for key,offer in offers.items():
        e = reports[key]
        samples = e['samples']
        ids = [(r['seq'],role_slot[r['sink']]) for r in samples]
        expected = {(2*e['burst']+j,slot) for j in (0,1) for slot in range(len(roles))}
        if compact_trace:
            trace[key] = {k:compact_trace[k] for k in expected if k in compact_trace}
        if len(ids)!=len(expected) or set(ids)!=expected or set(trace[key])!=expected:
            raise ValueError(f'Incomplete two-round sender evidence for {key}')
        for ident,s in zip(ids,samples):
            delay = trace[key][ident]-s['tx_router_ns']
            if delay < 0:
                raise ValueError(f'Kernel dequeue preceded submission for {key}')
            local_queue.append(delay/1e6)
        for j in (0,1):
            group = [trace[key][(2*e['burst']+j,i)] for i in range(len(roles))]
            launch_spans.append((max(group)-min(group))/1e6)
        for i in range(len(roles)):
            pair_gaps.append((trace[key][(2*e['burst']+1,i)]-trace[key][(2*e['burst'],i)])/1e6)
        created = int(offer['created_mono_ns'])
        tick = e['scheduled_tick_ns']
        replies = [s['reply_router_ns'] for s in samples if 'reply_router_ns' in s]
        last = max(replies) if len(replies)==len(samples) else None
        usable = sum(s['status']=='ok' for s in samples)
        v = e['forecast']
        published = e['published_source_ns']
        def ready(t):
            return bool(v and v['reference'] and t < withdrawals.get(v['version'],float('inf'))
                        and published <= t <= v['expires_router_ns'])
        origin = offer.get('plan_origin', 'measured' if offer['first_send_ns'] else 'missing-plan')
        used = bool(offer['first_send_ns'] and origin=='measured' and v and
                    str(v['version'])==offer['pico_version'] and published<=int(offer['decision_ns']))
        rows.append(dict(zip(columns, (*key,len(expected),len(replies),usable,int(last is not None and last<=tick),
                    int(last is not None and last<=created),int(ready(tick)),int(ready(created)),int(used),
                    origin,int(bool(offer['first_send_ns'])),
                    (created-last)/1e6 if last is not None else '',(created-published)/1e6))))
    with (folder/'scheduled-probes-by-update.csv').open('w',newline='') as stream:
        writer = csv.DictWriter(stream,columns)
        writer.writeheader()
        writer.writerows(rows)
    if not any(r['replies'] for r in rows):
        raise ValueError('No XDP replies for any scheduled application probe')
    return dict(offers=len(rows), **{k:sum(r[k] for r in rows) for k in columns[2:10]},
                round_egress_span_ms=distribution(launch_spans), per_sink_pair_gap_ms=distribution(pair_gaps),
                submission_to_dequeue_ms=distribution(local_queue))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('arm_folder', type=Path)
    args = parser.parse_args()
    with (args.arm_folder/'manifest.csv').open() as stream:
        n = len({r['receiver'] for r in csv.DictReader(stream)})
    result = score(args.arm_folder, [f'sink-{i+1}' for i in range(n)])
    print(json.dumps(result,indent=2))
