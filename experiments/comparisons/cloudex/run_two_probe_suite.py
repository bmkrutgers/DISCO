"""Finish the stable two-probe run, run changing paths, and score both receiver trust cases."""
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from pico_access_metrics import deadline_counts, deadline_row
from run_pico_scale import CADENCES, TWO_PROBE_CADENCES, ROOT
from score_two_probe import score_arm


ARMS = ('disco', 'cloudex-continuous')
STEP_SECONDS = 5


def campaign(folder):
    # The running controller rewrites this file after each arm.
    for retry in range(6):
        try:
            return json.loads((folder/'campaign.json').read_text())
        except json.JSONDecodeError:
            if retry == 5:
                raise
            time.sleep(.2)


def check_config(state, changing):
    expected = dict(repeats=3, updates_per_arm=5000, receivers=16, cross_traffic_mbps=100,
                    added_forward_delay_ms=10, application_interval_ms=40, completion_budget_ms=15,
                    ddp_initial_headroom_ms=12, probe_settings=(TWO_PROBE_CADENCES if state.get('grouped_priority_beacons')
                                                               else {a:CADENCES[a] for a in ARMS}),
                    condition='repeated-path-change' if changing else 'static-10ms')
    if changing:
        expected.update(step_interval_s=STEP_SECONDS, step_count_per_arm=39, sink1_delay_ms=[0,20])
    differences = [key for key,value in expected.items() if state.get(key) != value]
    if differences:
        raise ValueError('Campaign settings differ: '+', '.join(differences))


def check_complete(folder, changing):
    state = campaign(folder)
    check_config(state, changing)
    expected = {(rep, arm) for rep in range(1,4) for arm in ARMS}
    entries = state['arms']
    if (state['status'] != 'complete' or not state['router_restored'] or len(entries) != len(expected)
            or {(r['repeat'],r['arm']) for r in entries if r['complete']} != expected):
        raise ValueError(f'Incomplete campaign or router cleanup in {folder}: {state.get("error",state["status"])}')
    return state


def write_csv(path, rows):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def score_condition(folder, changing):
    state = check_complete(folder, changing)
    rows, claims = [], []
    for rep in range(1, 4):
        for arm in ARMS:
            path = folder/f'rep-{rep:02d}'/arm
            labels = dict(condition=state['condition'], repeat=rep, arm=arm)
            with (path/'client0.csv').open() as stream:
                if 'payload_visible_mono_ns' not in next(csv.reader(stream)):
                    raise ValueError(f'Missing live socket observation in {path}')
            normal, audit = score_arm(path, state)
            with (path/'sink-1-access.csv').open() as stream:
                socket_scores = deadline_counts(csv.DictReader(stream))
            if socket_scores['offered'] != normal['offered'] or not socket_scores['bounded']:
                raise ValueError(f'Incomplete socket access observations in {path}')
            for access, totals in [('honest_callback',normal), ('sink-1_socket',socket_scores)]:
                rows.append(deadline_row(totals, **labels, access=access))
            claims.append(dict(**labels, **{key:audit[key] for key in
                        ('swap_count','swap_flagged','control_count','control_accepted','ineligible_rounds')}))
    return rows, claims


def scale_controllers():
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            args = p.read_bytes().split(b'\0')
            if p.stat().st_uid != os.getuid() or not Path(os.fsdecode(args[0])).name.startswith('python'):
                continue
            if any(Path(os.fsdecode(a)).name == 'run_pico_scale.py' for a in args[1:]):
                yield int(p.parent.name)
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stable', type=Path, help='existing stable campaign, running or complete')
    args = parser.parse_args()
    if not sys.platform.startswith('linux'):
        parser.error('Run on the Ubuntu controller that owns the live allocation')
    import fcntl
    import tempfile
    stable = args.stable.resolve()
    state = campaign(stable)
    check_config(state, False)
    output = stable/'all-conditions'
    output.mkdir(exist_ok=True)
    with (Path(tempfile.gettempdir())/f'disco-cadence-{os.getuid()}.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(2, 'Another cadence suite is already running.\n')
        print(f'Following {stable}. Suite output: {output}', flush=True)
        previous = None
        while state['status'] == 'running':
            if not list(scale_controllers()):
                state = campaign(stable)
                if state['status'] == 'running':
                    raise RuntimeError(f'Stable run is marked running but its controller is absent: {stable}')
                break
            if len(state['arms']) != previous:
                previous = len(state['arms'])
                print(f'Stable run: {previous}/6 arms recorded', flush=True)
            time.sleep(10)
            state = campaign(stable)
        check_complete(stable, False)
        changing = output/'changing-paths'
        if not changing.exists():
            if not state.get('batch_beacons') or not state.get('weighted_recovery'):
                raise ValueError('The stable run predates the current two-probe sender. Both conditions require matching senders.')
            # The stable controller may still be printing its final summary.
            while list(scale_controllers()):
                time.sleep(2)
            cmd = [sys.executable,'-u',str(ROOT/'run_pico_scale.py'),'--compare-two-probe',
                   '--updates','5000','--repeats','3','--cross-traffic-mbps','100',
                   '--path-changes','--step-interval-s',str(STEP_SECONDS),'--output',str(changing)]
            print('Starting changing paths', flush=True)
            subprocess.run(cmd, cwd=ROOT, check=True)
        changing_state = campaign(changing)
        if any(bool(changing_state.get(k)) != bool(state.get(k)) for k in ('grouped_priority_beacons','batch_beacons','weighted_recovery')):
            raise ValueError('Stable and changing runs used different two-probe senders')
        checks, audits = [], []
        for folder, dynamic in [(stable,False),(changing,True)]:
            rows, claims = score_condition(folder, dynamic)
            checks.extend(rows)
            audits.extend(claims)
        write_csv(output/'access-15-25ms-by-repeat.csv', checks)
        write_csv(output/'false-claims-by-repeat.csv', audits)
        print(f'Complete: {output}', flush=True)


if __name__ == '__main__':
    main()
