"""Compare equal-budget DISCO campaigns on the same application and TCP seeds."""
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from analyze_paired_recovery import read_csv, write_csv


def steady_phase(start, end, steps):
    """Use samples outside each switch bracket and its first 500 ms."""
    phase = 0
    for step in steps:
        if end < step['before_ns']:
            break
        if start < step['after_ns'] + 500_000_000:
            return None
        phase = step['sink1_ms']
    return phase


def check_phases(arm):
    steps = json.loads((arm/'path-changes.json').read_text())
    run = json.loads((arm/'run.json').read_text())
    applied = [s['delay'] for s in run['router_steps']]
    if applied != [f"{s['sink1_ms']}ms" for s in steps] or not run['sink1_restored']:
        raise ValueError(f'Router delay or restoration mismatch in {arm}')
    offers = [r for r in read_csv(arm/'manifest.csv') if r['receiver']=='0']
    callbacks = {(r['coflow_id'],r['message_id']):r for r in read_csv(arm/'application-access.csv')}
    flow = int(offers[0]['coflow_id'])
    expected = {f'sink-{i}' for i in range(1,17)}
    ranges, slowest, outcomes = defaultdict(list), defaultdict(list), defaultdict(list)
    with (arm/'observations.jsonl').open() as stream:
        for line in stream:
            event = json.loads(line)
            if event['target_coflow'] != flow:
                continue
            rounds = defaultdict(list)
            for sample in event['samples']:
                rounds[sample['seq']].append(sample)
            for samples in rounds.values():
                if {s['sink'] for s in samples} != expected or any(s['status']!='ok' for s in samples):
                    continue
                phase = steady_phase(min(s['tx_router_ns'] for s in samples),
                                     max(s['reply_router_ns'] for s in samples), steps)
                if phase is None:
                    continue
                delays = [s['forward_mid_ms'] for s in samples]
                ranges[phase].append(max(delays)-min(delays))
                slowest[phase].append(max(delays))
    for offer in offers:
        created = int(offer['created_mono_ns'])
        phase = steady_phase(created, created, steps)
        if phase is not None:
            outcomes[phase].append(callbacks[offer['coflow_id'], offer['message_id']])
    result = []
    for phase, measurements in sorted(ranges.items()):
        apps = outcomes[phase]
        bounded = [r for r in apps if r['status']=='bounded']
        timely = [r for r in bounded if float(r['completion_high_ms'])<=40]
        late = sum(float(r['completion_low_ms'])>40 for r in bounded)
        result.append(dict(sink1_added_ms=phase, usable_steady_probe_rounds=len(measurements),
                           median_measured_spread_ms=round(median(measurements),3),
                           median_slowest_forward_ms=round(median(slowest[phase]),3),
                           steady_offers=len(apps), steady_deadline40=len(timely), steady_confirmed_late=late,
                           steady_uncertain_deadline=len(bounded)-len(timely)-late,
                           steady_without_bound=len(apps)-len(bounded),
                           steady_joint=sum(float(r['gap_high_ms'])<=5 for r in timely)))
    if len(result)!=2:
        raise ValueError(f'Missing steady phase in {arm}')
    return result


def compare(original, increased, output):
    pairs = []
    phases = []
    for folder in (original, increased):
        cfg = json.loads((folder/'campaign.json').read_text())
        if not (cfg.get('equal_probe_budget') and cfg['status']=='complete' and cfg['router_restored']):
            raise ValueError(f'Incomplete equal-budget campaign {folder}')
        arms = read_csv(folder/'paired-recovery-arms.csv')
        workload = {(r['repeat'],r['design']):(r['planned_gaps_sha256'], r['tcp_seed'],r['target_probe_dequeues'])
                    for r in arms}
        pairs.append(workload)
        for r in arms:
            measurements = check_phases(folder/r['repeat']/r['design'])
            if [v['sink1_added_ms'] for v in measurements] != cfg['sink1_delay_ms']:
                raise ValueError(f'Unexpected delay phases in {folder}')
            for phase in measurements:
                phases.append(dict(campaign=folder.name, fixed_sink16_ms=cfg['added_forward_delay_ms'],
                                   repeat=r['repeat'], design=r['design'], **phase))
    if pairs[0]!=pairs[1]:
        raise ValueError('Workload or probe budget differed between campaigns')
    write_csv(output, phases)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('original','increased','output'):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    compare(args.original,args.increased,args.output)
