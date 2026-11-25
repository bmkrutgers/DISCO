"""Rescore two-probe DISCO and CloudEx-style captures and audit synthetic application claims."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path

from run_pico_disco import PICO  # Adds the deployed stub modules to the import path.
from audit_claims import classify
from pico_access_metrics import deadline_counts, deadline_row


def read_csv(path):
    with path.open(newline='') as stream:
        yield from csv.DictReader(stream)


def score_arm(path, cfg):
    meta = json.loads((path/'run.json').read_text())
    expected = (2,100) if path.name == 'disco' else (1,25)
    if (meta['status'] != 'complete' or (meta['rounds'],meta['hz']) != expected
            or meta['interval_ms'] != 40 or meta['arm'] != path.name):
        raise ValueError(f'Unexpected arm or settings in {path}')
    offers = { (r['coflow_id'],r['message_id']):int(r['created_mono_ns'])
               for r in read_csv(path/'manifest.csv') if r['receiver']=='0' }
    keys = set()
    rows = list(read_csv(path/'application-access.csv'))
    for r in rows:
        key = (r['coflow_id'], r['message_id'])
        if key in keys:
            raise ValueError(f'Duplicate application score in {path}')
        keys.add(key)
    scores = deadline_counts(rows)
    if keys != offers.keys() or len(offers) != cfg['updates_per_arm']:
        raise ValueError(f'Incomplete application offers in {path}')
    start, end = min(offers.values()), max(offers.values()) + 40_000_000
    audit = Counter()
    roles = ('sink-1','sink-16','sink-2')
    seen_swaps, seen_controls = set(), set()
    with (path/'observations.jsonl').open() as stream:
        for line in stream:
            event = json.loads(line)
            if event['session'] != meta['session']:
                raise ValueError(f'Wrong probe session in {path}')
            groups = defaultdict(dict)
            for r in event['samples']:
                if r['sink'] in roles and start <= r['tx_router_ns'] < end:
                    groups[r['seq']][r['sink']] = r
            for seq, samples in groups.items():
                if any(s not in samples or samples[s]['status'] != 'ok' for s in roles):
                    audit['ineligible_rounds'] += 1
                    continue
                evidence = {(event['session'],s,seq):r for s,r in samples.items()}
                for s, donor in zip(roles, ('sink-16','sink-1','sink-2')):
                    control = s == donor
                    claim = dict(session=event['session'], sink=s, seq=seq,
                                 claimed_forward_ns=round(samples[donor]['forward_mid_ms']*1e6))
                    verdict = classify(claim, evidence, seen_controls if control else seen_swaps)
                    if verdict not in ('consistent','inconsistent'):
                        raise ValueError(f'Invalid audit case in {path}: {verdict}')
                    audit['control_count' if control else 'swap_count'] += 1
                    audit['control_accepted' if control else 'swap_flagged'] += int(
                        verdict == ('consistent' if control else 'inconsistent'))
    return scores, audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaigns', type=Path, nargs='+')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = []
    for folder in args.campaigns:
        cfg = json.loads((folder/'campaign.json').read_text())
        if cfg['status'] != 'complete':
            raise ValueError(f'Incomplete campaign {folder}')
        for arm in ('disco','cloudex-continuous'):
            pooled, audit = Counter(), Counter()
            for rep in range(1, cfg['repeats']+1):
                scores, claims = score_arm(folder/f'rep-{rep:02d}'/arm, cfg)
                pooled.update(scores)
                audit.update(claims)
            scores = deadline_row(pooled, campaign=str(folder), condition=cfg['condition'], arm=arm)
            report.append(dict(**scores, timely=scores['timely_15ms'], joint=scores['joint_15ms'],
                               timely_pct=scores['timely_15ms_pct'], joint_pct=scores['joint_15ms_pct'],
                               swap_count=audit['swap_count'], swap_flagged=audit['swap_flagged'],
                               control_count=audit['control_count'], control_accepted=audit['control_accepted'],
                               ineligible_rounds=audit['ineligible_rounds']))
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open('x',newline='') as stream:
        writer = csv.DictWriter(stream,report[0].keys())
        writer.writeheader()
        writer.writerows(report)
    for row in report:
        print(row)


if __name__ == '__main__':
    main()
