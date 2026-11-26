"""Compare honest release with one receiver observing an update as soon as it is available."""
import argparse
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pico_access_metrics import deadline_counts, deadline_row, score_access
from run_pico_disco import arrival_interval


def read_counts(path, expected):
    with path.open(newline='') as stream:
        counts = deadline_counts(csv.DictReader(stream))
    if counts['offered'] != expected:
        raise ValueError(f'Expected {expected} offers in {path}, got {counts["offered"]}')
    return counts


def compare(folder, repeats, scratch):
    cfg = json.loads((folder/'campaign.json').read_text())
    conditions = defaultdict(Counter)
    for rep in repeats or range(1, cfg['repeats'] + 1):
        for arm in ('disco', 'cloudex-continuous'):
            path = folder/f'rep-{rep:02d}'/arm
            meta = json.loads((path/'run.json').read_text())
            if meta['arm'] != arm or meta['status'] != 'complete' or 'sink-1' not in meta['roles']:
                raise ValueError(f'Expected a complete matching arm in {path}')
            expected = cfg['updates_per_arm']
            conditions[arm, 'honest_callback'].update(read_counts(path/'application-access.csv', expected))
            idx = meta['roles'].index('sink-1')
            with (path/f'client{idx}.csv').open() as stream:
                socket_capture = 'payload_visible_mono_ns' in next(csv.reader(stream))
            point = 'socket' if socket_capture else 'kernel'
            events = []
            with (path/'observations.jsonl').open() as stream:
                for line in stream:
                    event = json.loads(line)
                    if event['session'] != meta['session'] or event['burst'] != len(events):
                        raise ValueError(f'Invalid clock evidence in {path}')
                    events.append({k:event[k] for k in ('clock_before','clock_after')})
            output = scratch/'access.csv'
            score_access(path, meta['roles'], events, arrival_interval, cfg['completion_budget_ms'],
                         first_access=('sink-1',point), output=output)
            label = 'sink-1_socket' if socket_capture else 'sink-1_kernel_proxy'
            conditions[arm, label].update(read_counts(output, expected))
            print(f'{path}: scored {expected} updates using {label}', flush=True)
    return [deadline_row(counts, campaign=str(folder), condition=cfg['condition'],
                         initial_headroom_ms=cfg['ddp_initial_headroom_ms'], arm=arm, access=access)
            for (arm, access), counts in conditions.items()]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaigns', type=Path, nargs='+')
    parser.add_argument('--repeat', type=int, help='score a single completed repeat')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        results = [row for folder in args.campaigns for row in
                   compare(folder, [args.repeat] if args.repeat is not None else None, Path(tmp))]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', newline='') as stream:
        writer = csv.DictWriter(stream, results[0].keys())
        writer.writeheader()
        writer.writerows(results)
    print(args.output)
