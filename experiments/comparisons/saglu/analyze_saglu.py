"""Pool first-socket-read measurements and check the sender's ping-based holds."""
import argparse
import csv
import json
import re
from bisect import bisect_right
from pathlib import Path
from statistics import median

from analyze_paired_recovery import write_csv


def read_rows(path):
    with path.open(newline='') as stream:
        yield from csv.DictReader(stream)


def audit_ping(arm, manifest, divisor, roles):
    # Replay each decision using only the source's send/reply timestamps.
    reports = {}
    with (arm / 'observations.jsonl').open() as stream:
        for line in stream:
            event = json.loads(line)
            reports[int(event['burst']) + 1] = event
    for row in manifest:
        if row['pico_status'] != 'ready':
            continue
        event = reports[int(row['pico_version'])]
        if not int(event['published_source_ns']) <= int(row['decision_ns']) < int(row['valid_until_ns']):
            raise ValueError(f'{arm}: ping decision outside its evidence interval')
        samples = event['samples']
        pings = [median(s['reply_router_ns'] - s['tx_router_ns'] for s in samples
                        if s['sink'] == role and 'reply_router_ns' in s) for role in roles]
        reference = max(p for p in pings if p < 200_000_000)
        gap_ms = max(0, reference - pings[int(row['receiver'])]) / (divisor * 1e6)
        if int(row['planned_hold_us']) != 1000 * int(gap_ms + 0.5):
            raise ValueError(f"{arm}: ping hold differs at update {row['message_id']}")


def analyze(root):
    state = json.loads((root / 'campaign.json').read_text())
    if state['status'] != 'complete' or not state['queues_restored']:
        raise ValueError('Campaign must have finished and restored its queues')
    legacy = 'methods' not in state
    methods = {'D': None, 'rtt-gap': 1, 'half-rtt-gap': 2} if legacy else dict.fromkeys(state['methods'])
    conditions = { (r['condition'], r['method'], int(r['repeat'])): r
                   for r in read_rows(root / 'comparison.csv') }
    pooled = []
    for condition in state['return_ms']:
        for method, divisor in methods.items():
            sockets, holds = [], []
            app_rtts = [[], []]
            weighted = 0
            for rep in range(1, state['repeats'] + 1):
                arm = root / f'{condition}-{rep}-{method}'
                run = json.loads((arm / 'run.json').read_text())
                manifest = list(read_rows(arm / 'manifest.csv'))
                if run['status'] != 'complete':
                    raise ValueError(f'{arm}: incomplete run')
                if method == 'saglu-app-ping':
                    audit_players(arm, run, manifest, state['warmup'])
                else:
                    if not run['trace_verified']:
                        raise ValueError(f'{arm}: missing verified sender trace')
                    path = conditions[condition, method, rep]
                    for role, expected in zip(('A', 'B'), state['forward_ms']):
                        if abs(float(path[f'forward_{role}_ms']) - expected) > 3:
                            raise ValueError(f'{arm}: forward measurement inconsistent with path setup')
                if divisor:
                    audit_ping(arm, manifest, divisor, state['roles'])
                elif method == 'D':
                    weighted += sum(r['receiver'] == '0' and r['plan_origin'] == 'weighted'
                                    for r in manifest)
                holds.extend(int(r['planned_hold_us']) / 1000 for r in manifest
                             if r['receiver'] == '0' and r.get('plan_ack_ns',True))
                for r in read_rows(arm/'receipts.csv'):
                    if r['status'] == 'received':
                        app_rtts[int(r['receiver'])].append(float(r['feedback_rtt_us'])/1000)
                sockets.extend(read_rows(arm / 'socket-access.csv'))
            bounded = [r for r in sockets if r['status'] == 'bounded']
            gaps = [float(r['gap_high_ms']) for r in bounded]
            completion = [float(r['completion_high_ms']) for r in bounded]
            row = dict(condition=condition, method=method, offered=len(sockets), bounded=len(bounded),
                       weighted_updates=weighted,
                       median_hold_A_ms=median(holds), median_gap_upper_ms=median(gaps),
                       median_completion_upper_ms=median(completion))
            if not legacy:
                row.update(median_app_rtt_A_ms=median(app_rtts[0]),median_app_rtt_B_ms=median(app_rtts[1]))
            if len(sockets) != state['repeats'] * state['updates']:
                raise ValueError(f'{condition} {method}: incomplete offer count')
            for g in (1, 5):
                for d in (15, 25, 40):
                    row[f'sync{g}_deadline{d}'] = sum(x <= g and y <= d for x, y in zip(gaps, completion))
            pooled.append(row)
    write_csv(root / 'pooled.csv', pooled)
    return pooled


def audit_players(arm, run, manifest, warmup):
    from saglu_sender import player_delays
    if run['xdp'] or not run['queues_restored'] or run['qdisc_kind'] != 'prio/netem':
        raise ValueError(f'{arm}: invalid SAGLU environment')
    polls = json.loads((arm/'player-polls.json').read_text())
    receipts = set()
    for filename in ('receipts.csv','warmup-receipts.csv'):
        for row in read_rows(arm/filename):
            if row['status'] == 'received':
                receipts.add((int(row['receiver']),round(float(row['feedback_rtt_us'])*1000),
                              int(row['planned_hold_us'])))
    times = [p['at_ns'] for p in polls]
    if any(abs(b-a-5_000_000_000)>150_000_000 for a,b in zip(times,times[1:])):
        raise ValueError(f'{arm}: unexpected poll interval')
    for p in polls:
        if any(not h or any(not sent < ack <= p['at_ns'] for sent,ack,hold in h) for h in p['samples']):
            raise ValueError(f'{arm}: invalid application RTT sample')
        for i,history in enumerate(p['samples']):
            if any((i,ack-sent,hold) not in receipts for sent,ack,hold in history):
                raise ValueError(f'{arm}: poll RTT absent from application receipts')
        if player_delays(p['samples'],run.get('ping_divisor',1)) != (p['ping_ms'],p['path_ms'],p['holds_ms']):
            raise ValueError(f'{arm}: player-ping replay differs')
    for row in manifest:
        i = bisect_right(times,int(row['decision_ns']))-1
        if i < 0 or int(row['planned_hold_us']) != 1000*polls[i]['holds_ms'][int(row['receiver'])]:
            raise ValueError(f'{arm}: flow delay differs from latest poll')
    stats = (arm/'qdisc.txt').read_text()
    count = len(run.get('roles', (1,2)))
    for i in range(1,count+1):
        found = re.search(rf'qdisc netem 7a{i:02x}: [^\n]*\n\s*Sent \d+ bytes (\d+) pkt',stats)
        if not found or int(found[1]) != warmup + len(manifest)//count:
            raise ValueError(f'{arm}: unexpected packet count at player queue {i}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign', type=Path)
    for result in analyze(parser.parse_args().campaign):
        print(result)
