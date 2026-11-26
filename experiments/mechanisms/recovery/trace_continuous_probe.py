"""Join existing PICO, sender, qdisc and application logs. All input is read-only."""
import argparse
from bisect import bisect_right
from collections import defaultdict
import csv
import json
from pathlib import Path


def rows(path):
    with path.open() as stream:
        yield from csv.DictReader(stream)


def activity(folder):
    sweeps = set()
    publications = []
    with (folder/'observations.jsonl').open() as stream:
        for line in stream:
            event = json.loads(line)
            publications.append(event['published_source_ns'])
            for field in ('clock_before', 'clock_after'):
                clocks = [c for c in event[field].values() if c]
                if clocks:
                    # Inner span of one sweep, from selected clock exchanges.
                    sweeps.add((min(c['t1'] for c in clocks),max(c['t4'] for c in clocks)))
    return sorted(sweeps),sorted(publications)


def trace(folder):
    steps = json.loads((folder/'path-changes.json').read_text())
    applications = {r['message_id']:r for r in rows(folder/'application-access.csv')}
    net = {r['message_id']:r for r in rows(folder/'arrival-gaps.csv')}
    manifest = {r['message_id']:r for r in rows(folder/'manifest.csv') if r['receiver']=='0'}
    coflow = next(iter(manifest.values()))['coflow_id']
    sends = defaultdict(list)
    for r in rows(folder/'verified.csv'):
        assert r['coflow_id']==coflow and r['qdisc_trace_status']=='verified'
        sends[r['message_id']].append(int(r['server_send_ns']))
    qdisc = {}
    with (folder/'dequeue.log').open() as stream:
        for line in stream:
            if f' coflow={coflow} ' in line:
                r = dict(field.split('=',1) for field in line.split() if '=' in field)
                if r['receiver']==manifest[r['message']]['reference_receiver']:
                    qdisc[r['message']] = r
    sweeps,publications = activity(folder)
    starts = [lo for lo,hi in sweeps]
    for msg,m in manifest.items():
        born = int(m['created_mono_ns'])
        a = applications[msg]
        state = [s for s in steps if s['after_ns']<=born]
        delay = state[-1]['sink1_ms'] if state else 0
        stable = all(born<s['before_ns']-500_000_000 or born>s['after_ns']+500_000_000 for s in steps)
        row = dict(campaign=folder.parent.parent.name,repeat=folder.parent.name,message_id=msg,
                   stable=stable,sink1_ms=delay,status=a['status'],reference=m['reference_receiver'])
        if a['status']=='bounded':
            d = qdisc[msg]
            first = int(m['first_send_ns'])
            ack = int(m['plan_ack_ns'])
            ready = int(d['ready_ns'])
            leave = int(d['ref_dequeue_ns'])
            assert born<=ack<=first<=ready<=leave and len(sends[msg])==16
            i = bisect_right(starts,first)-1
            last_net = net[msg]['last_high_ns']
            row.update(gap=float(a['gap_high_ms']),completion=float(a['completion_high_ms']),
                       clock_sweep_at_first_send=i>=0 and first<=sweeps[i][1],
                       publication_near_first_send=bisect_right(publications,first)>bisect_right(publications,first-2_000_000),
                       create_to_ack=(ack-born)/1e6,assembly=(ready-first)/1e6,
                       first_to_last_send=(max(sends[msg])-min(sends[msg]))/1e6,
                       ready_to_dequeue=(leave-ready)/1e6,create_to_dequeue=(leave-born)/1e6,
                       dequeue_to_last_kernel_upper=(int(last_net)-leave)/1e6 if last_net else None,
                       dequeue_to_last_app_upper=float(a['completion_high_ms'])-(leave-born)/1e6)
        yield row


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folders',type=Path,nargs='+',help='completed DISCO arm directories')
    parser.add_argument('--output',required=True,type=Path)
    args = parser.parse_args()
    records = [r for folder in args.folders for r in trace(folder)]
    args.output.parent.mkdir(exist_ok=True,parents=True)
    with args.output.open('w',newline='') as stream:
        writer = csv.DictWriter(stream,dict.fromkeys(k for r in records for k in r))
        writer.writeheader()
        writer.writerows(records)
