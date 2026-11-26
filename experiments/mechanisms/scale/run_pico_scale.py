"""Compare stock Linux FQ with PICO-fed DISCO on the live 16-receiver allocation."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

from experiments.layout import SOURCE_DIRS
from pico_scale_metrics import summarize
from disco_udp import initial_release_ms
from cross_traffic import DEFAULT_SIMULATOR
from run_pico_disco import ROOT, load_inventory, run_arm, save
from run_pico_reference import delayed_path
from run_stub import ssh


# round_hz is the within-burst rate for the basic DISCO arm.
CADENCES = {
    'disco': dict(round_hz=100, rounds_per_report=2, label='DISCO two-probe burst'),
    'disco-continuous': dict(round_hz=25, rounds_per_report=1, label='DISCO every 40 ms'),
    'cloudex-continuous': dict(round_hz=25, rounds_per_report=1, label='Adaptive receiver release'),
}
TWO_PROBE_CADENCES = {
    'disco': dict(CADENCES['disco'], label='DISCO continuous two-round reports'),
    'cloudex-continuous': CADENCES['cloudex-continuous'],
}

ADAPTIVE_COMPARISON = {
    'disco-adaptive': dict(round_hz=25, rounds_per_report=1, label='DISCO adaptive probes'),
    'disco-continuous': CADENCES['disco-continuous'],
    'cloudex-continuous': CADENCES['cloudex-continuous'],
}


def source_hashes():
    """Identify controller and deployed sources even on a shared mount without Git."""
    package = ROOT / 'pico-xdp-emulab'
    hashes = {}
    for directory in (ROOT, ROOT/'experiments', *SOURCE_DIRS, ROOT/'tests',
                      package/'pico-beacon-stub', package/'pico-standalone'):
        for path in sorted(directory.iterdir()):
            if path.is_file() and (path.name == 'Makefile' or path.suffix in ('.py', '.c', '.h')):
                if path.name.endswith('.mod.c'):
                    continue
                data = path.read_bytes().replace(b'\r\n', b'\n')
                hashes[path.relative_to(ROOT).as_posix()] = hashlib.sha256(data).hexdigest()
    return hashes


def prior_fq_runs(folder, inv, state):
    previous = json.loads((folder/'campaign.json').read_text())
    fields = ('repeats', 'updates_per_arm', 'receivers', 'slow_receiver', 'added_forward_delay_ms',
              'application_interval_ms', 'rounds_per_burst', 'probe_rounds_per_second',
              'hold_bucket_us', 'source', 'disco_batch_plan')
    if (previous.get('cross_traffic_mbps', 0) or previous.get('status') not in ('failed', 'partial') or not previous.get('router_restored')
            or any(previous.get(k) != state[k] for k in fields)):
        raise ValueError('Expected a stopped campaign with verified router cleanup and matching settings')
    reusable = {}
    for row in previous['arms']:
        if row['arm'] != 'fq' or not row['complete']:
            continue
        rep = row['repeat']
        path = folder/f'rep-{rep:02d}'/'fq'
        meta = json.loads((path/'run.json').read_text())
        metrics = json.loads((path/'metrics.json').read_text())
        if (meta['status'] != 'complete' or meta['arm'] != 'fq' or meta['qdisc_kind'] != 'fq'
                or meta['topology'] != inv or metrics['sent'] != state['updates_per_arm']
                or metrics['delivered'] != metrics['sent'] or not (path/'arrival-gaps.csv').is_file()):
            raise ValueError(f'FQ data or inventory mismatch in {path}')
        reusable[rep, 'fq'] = path
    return reusable


def prior_adaptive_runs(folder, previous, inv, state):
    """Carry forward only completed arms with the same topology and experiment settings."""
    if ('adaptive_policy' not in previous and previous.get('disco_batch_plan') ==
            'local rtnetlink ACK before first send; skip if no fresh plan'):
        previous = dict(previous, disco_batch_plan='local rtnetlink ACK before first send')
    ignored = {'status', 'arms', 'router_restored', 'router_queue', 'error', 'continued_from',
               'adaptive_policy', 'grouped_priority_beacons','batch_beacons'}
    if ({k:v for k,v in previous.items() if k not in ignored} !=
            {k:v for k,v in state.items() if k not in ignored}):
        raise ValueError('Restart settings differ from the original adaptive comparison')
    reusable = {}
    for row in previous['arms']:
        if not row['complete']:
            continue
        rep, arm = row['repeat'], row['arm']
        if arm.startswith('disco') and previous.get('batch_beacons') != state.get('batch_beacons'):
            continue
        if arm.startswith('disco') and previous.get('grouped_priority_beacons') != state.get('grouped_priority_beacons'):
            continue
        if arm == 'disco-adaptive' and previous.get('adaptive_policy') != state.get('adaptive_policy'):
            continue
        if arm not in ADAPTIVE_COMPARISON or not 1 <= rep <= state['repeats'] or (rep,arm) in reusable:
            raise ValueError(f'Unexpected completed arm {row}')
        path = folder/f'rep-{rep:02d}'/arm
        meta = json.loads((path/'run.json').read_text())
        metrics = json.loads((path/'metrics.json').read_text())
        required = ['application-access.csv', 'measured-probe-budget.json', 'probe-cadence.csv']
        if state.get('step_count_per_arm'):
            required += ['post-change-access.csv','path-changes.json']
        if (meta['status'] != 'complete' or meta['arm'] != arm or meta['topology'] != inv
                or metrics['offered'] != state['updates_per_arm'] or metrics['delivered'] != metrics['sent']
                or (arm.startswith('disco-') and not meta['trace_verified'])
                or (state.get('step_count_per_arm') and not meta['sink1_restored'])
                or not all((path/name).is_file() for name in required)):
            raise ValueError(f'Incomplete evidence or mismatched topology in {path}')
        reusable[rep, arm] = path
    return reusable


@contextmanager
def campaign_connections(inv):
    with tempfile.TemporaryDirectory(prefix='disco-ssh-', dir='/tmp') as folder:
        old = os.environ.get('DISCO_CAMPAIGN_SSH_DIR')
        os.environ['DISCO_CAMPAIGN_SSH_DIR'] = folder
        try:
            yield
        finally:
            try:
                for role in inv['nodes']:
                    cmd = ssh(inv['nodes'], inv['user'], role, '')[:-1]
                    subprocess.run([cmd[0], '-O', 'exit', *cmd[1:]], capture_output=True, timeout=10)
            finally:
                if old is None:
                    del os.environ['DISCO_CAMPAIGN_SSH_DIR']
                else:
                    os.environ['DISCO_CAMPAIGN_SSH_DIR'] = old


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory', type=Path, default=ROOT / 'emulab-16.json')
    parser.add_argument('--updates', type=int, default=1000, help='application updates per arm')
    parser.add_argument('--repeats', type=int, default=3, help='number of runs per method')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--cross-traffic-mbps', type=int, default=0,
                        help='PSSS offered TCP load from sink-15 across router-2 to sink-1 (0 disables)')
    parser.add_argument('--simulator', type=Path, default=DEFAULT_SIMULATOR)
    parser.add_argument('--access-headroom-ms', type=int, metavar='MS',
                        help='compare DISCO with receiver hold-and-release at creation + MS (suggested: 25)')
    parser.add_argument('--completion-budget-ms', type=int, help='application deadline (continuous comparison: 25 ms; otherwise 40 ms)')
    parser.add_argument('--compare-plan-policies', action='store_true',
                        help='compare current DISCO, a freshness barrier and a predictive barrier on path changes')
    parser.add_argument('--continuous-probing', action='store_true',
                        help='compare basic DISCO and adaptive CloudEx-style release under continuous probing')
    parser.add_argument('--probe-hz', type=int, metavar='HZ',
                        help='continuous beacon rounds per second per receiver in both arms (default: 100)')
    parser.add_argument('--barrier-wait-ms', type=int, default=4)
    parser.add_argument('--probe-freshness-ms', type=int, default=250,
                        help='maximum age of the oldest probe used by a barrier plan')
    parser.add_argument('--quiet-baseline', type=Path,
                        help='compare loaded path-change runs with a completed matching quiet campaign')
    parser.add_argument('--path-changes', action='store_true',
                        help='switch sink-1 between 0 and 20 ms at the step interval; keep sink-16 at 10 ms')
    parser.add_argument('--rounds-per-burst', type=int, choices=(2, 5, 10, 25),
                        help='rounds per PICO report (continuous default: 2; burst default: 25)')
    parser.add_argument('--reuse-fq', type=Path, metavar='CAMPAIGN',
                        help='copy verified complete FQ arms from a matching interrupted campaign')
    parser.set_defaults(source='10.237.0.1', gateway='10.237.0.2', user=None,
                        short_bursts=True, early_withdrawal=False, continuous_change=False)
    parser.add_argument('--compare-probe-cadences', action='store_true',
                        help='two-probe DISCO, one round every 40 ms, and adaptive receiver release')
    parser.add_argument('--compare-adaptive-probes', action='store_true',
                        help='budget 25 rounds/s for adaptive DISCO, fixed DISCO and CloudEx-style release')
    parser.add_argument('--compare-two-probe', action='store_true',
                        help='two-probe DISCO at 100 Hz versus CloudEx-style release, with 15 and 25 ms deadline scores')
    parser.add_argument('--scheduled-probes', action='store_true',
                        help='schedule two priority probes per sink ahead of each two-probe application update')
    parser.add_argument('--compare-burst-sizes', action='store_true',
                        help='compare original two-round priority bursts with 28-byte and 20-byte requests')
    parser.add_argument('--compare-burst-rounds', action='store_true',
                        help='compare two, three and four priority rounds with 20-byte requests')
    parser.add_argument('--compare-app-intervals', action='store_true',
                        help='use compact two-round bursts at 20, 40 and 80 ms application intervals with equal run duration')
    parser.add_argument('--application-interval-ms', type=int, default=40)
    parser.add_argument('--path-skew-ms', type=int, default=10,
                        help='initial added delay at sink-16; changed sink-1 receives this delay plus 10 ms')
    parser.add_argument('--step-interval-s', type=int,
                        help='seconds between imposed path changes (default: 5)')
    parser.add_argument('--resume-adaptive', type=Path, metavar='CAMPAIGN',
                        help='continue an interrupted adaptive comparison into a fresh results directory')
    parser.add_argument('--paired-recovery', action='store_true',
                        help='compare compact scheduled and burst probes on matched fixed and jittered offers')
    parser.add_argument('--resume-paired',type=Path)
    parser.add_argument('--equal-probe-budget',action='store_true')
    parser.add_argument('--stress-cloudex', action='store_true',
                        help='compare D with adaptive receiver release on matched jittered offers')
    preview = parser.parse_args()
    if preview.resume_adaptive:
        previous = json.loads((preview.resume_adaptive/'campaign.json').read_text())
        if previous['status'] not in ('failed','partial') or previous.get('probe_settings') != ADAPTIVE_COMPARISON:
            parser.error('Expected a stopped adaptive-probe comparison')
        parser.set_defaults(compare_adaptive_probes=True, updates=previous['updates_per_arm'],
                            repeats=previous['repeats'], path_skew_ms=previous['added_forward_delay_ms'],
                            path_changes=bool(previous.get('step_count_per_arm')),
                            step_interval_s=previous.get('step_interval_s'),
                            completion_budget_ms=previous['completion_budget_ms'],
                            application_interval_ms=previous['application_interval_ms'],
                            cross_traffic_mbps=previous.get('cross_traffic_mbps',0))
    args = parser.parse_args() if preview.resume_adaptive else preview
    if args.output and args.output.parent == ROOT/'results' and args.output.name.startswith('live-'):
        job = ROOT/'experiment-queue'/args.output.name[5:]
        if (job/'saglu.json').is_file():
            from run_saglu import campaign
            return campaign(args, json.loads((job/'saglu.json').read_text()))
        if (job/'gstreamer.json').is_file():
            from run_gstreamer import campaign
            return campaign(args, json.loads((job/'gstreamer.json').read_text()))
        if (job/'scheduled-probes.json').is_file():
            args.scheduled_probes = json.loads((job/'scheduled-probes.json').read_text()) is True
        if (job/'compare-burst-sizes.json').is_file():
            args.compare_burst_sizes = json.loads((job/'compare-burst-sizes.json').read_text()) is True
        if (job/'compare-burst-rounds.json').is_file():
            args.compare_burst_rounds = json.loads((job/'compare-burst-rounds.json').read_text()) is True
        if (job/'compare-app-intervals.json').is_file():
            args.compare_app_intervals = json.loads((job/'compare-app-intervals.json').read_text()) is True
        if (job/'paired-recovery.json').is_file():
            args.paired_recovery = json.loads((job/'paired-recovery.json').read_text()) is True
        if (job/'equal-probe-budget.json').is_file():
            args.equal_probe_budget = json.loads((job/'equal-probe-budget.json').read_text()) is True
        if (job/'stress-cloudex.json').is_file():
            args.stress_cloudex = json.loads((job/'stress-cloudex.json').read_text()) is True
        if (job/'cloudex-control-start-ms.json').is_file():
            parser.error('This archived control used a manually supplied release delay')
        if (job/'path-skew-ms.json').is_file():
            args.path_skew_ms = json.loads((job/'path-skew-ms.json').read_text())
        if (job/'resume-paired.json').is_file():
            name = json.loads((job/'resume-paired.json').read_text())
            if Path(name).name != name or not name.startswith('live-'):
                parser.error('Expected a live campaign name under results')
            args.resume_paired = ROOT/'results'/name
    if args.stress_cloudex and (args.equal_probe_budget or args.resume_paired):
        parser.error('Select the CloudEx stress comparison with fresh arms')
    if args.equal_probe_budget or args.stress_cloudex:
        args.paired_recovery = True
    if args.resume_paired:
        args.paired_recovery = True
    if args.paired_recovery:
        args.compare_app_intervals = True
        if not args.path_changes:
            parser.error('Paired recovery needs path changes')
    burst_comparison = args.compare_burst_sizes or args.compare_burst_rounds or args.compare_app_intervals
    if burst_comparison and (not args.compare_two_probe or args.scheduled_probes or
                             sum((args.compare_burst_sizes, args.compare_burst_rounds, args.compare_app_intervals)) > 1):
        parser.error('Select one unscheduled burst comparison with --compare-two-probe')
    if args.scheduled_probes and not args.compare_two_probe:
        parser.error('--scheduled-probes requires --compare-two-probe')
    if not 1 <= args.path_skew_ms <= 250 or not 5 <= args.application_interval_ms <= 100:
        parser.error('Use path skew 1..250 ms and application interval 5..100 ms')
    if args.path_skew_ms != 10 and not (args.compare_adaptive_probes or args.equal_probe_budget or args.stress_cloudex):
        parser.error('Custom skew requires an adaptive, equal-budget or CloudEx stress comparison')
    if args.application_interval_ms != 40 and not args.compare_adaptive_probes:
        parser.error('Custom application interval requires --compare-adaptive-probes')
    cadences = ADAPTIVE_COMPARISON if args.compare_adaptive_probes else CADENCES
    if args.compare_two_probe:
        if (args.compare_probe_cadences or args.compare_adaptive_probes or args.application_interval_ms != 40
                or args.completion_budget_ms not in (None,15,25)):
            parser.error('The two-probe comparison uses a 40 ms application interval and 15 or 25 ms deadlines')
        args.compare_probe_cadences = True
        cadences = TWO_PROBE_CADENCES
        if args.compare_burst_sizes:
            cadences = {f'disco-burst-{size}':dict(round_hz=100, rounds_per_report=2,
                        label=f'Priority burst, {size}-byte request') for size in (20,28)}
        if args.compare_burst_rounds:
            cadences = {f'disco-rounds-{n}':dict(round_hz=100, rounds_per_report=n,
                        label=f'{n} rounds, 20-byte request') for n in (2,3,4)}
        if args.compare_app_intervals:
            if args.updates % 2 or args.updates > 2500:
                parser.error('Use an even update count up to 2500 at the reference 40 ms interval')
            cadences = {f'disco-app-{ms}ms':dict(round_hz=100, rounds_per_report=2, interval_ms=ms,
                        updates=args.updates*40//ms, warmup_updates=40000//ms,
                        label=f'{ms} ms application interval') for ms in (20,40,80)}
            if args.paired_recovery:
                cadences = {f'{design}-{pattern}-{ms}':dict(round_hz=100, rounds_per_report=2, interval_ms=ms,
                            updates=args.updates*40//ms, warmup_updates=40000//ms, design=design, pattern=pattern,
                            label=f'{design} {pattern} {ms} ms')
                            for pattern,ms in [('jitter',40),('fixed',40),('jitter',20),('jitter',80)]
                            for design in ('scheduled','burst')}
            if args.equal_probe_budget:
                cadences = {letter:dict(round_hz=100, rounds_per_report=2, interval_ms=40,
                            updates=args.updates, warmup_updates=1000, design=letter, pattern='jitter',
                            per_path_offsets=offsets, weighted_recovery=weighted,
                            label=f"{letter}: {'per-path' if offsets else 'common'} / {'weighted' if weighted else 'measured'}")
                            for letter,offsets,weighted in [('A',False,False),('B',False,True),
                                                          ('C',True,False),('D',True,True)]}
            if args.stress_cloudex:
                shared = dict(interval_ms=40, updates=args.updates, warmup_updates=1000, pattern='jitter')
                cadences = {'D': dict(shared, round_hz=100, rounds_per_report=2, design='scheduled',
                                      label='D: per-path probes with weighted recovery'),
                            'cloudex-continuous': dict(shared, design='receiver', **CADENCES['cloudex-continuous'])}
    if args.compare_adaptive_probes:
        if args.compare_probe_cadences:
            parser.error('Choose one cadence comparison')
        args.compare_probe_cadences = True
    if args.compare_probe_cadences:
        if (args.continuous_probing or args.probe_hz is not None or args.rounds_per_burst is not None):
            parser.error('The cadence comparison sets the probe rates and rounds per report')
        args.continuous_probing = True
        args.early_withdrawal = True
    if args.step_interval_s is not None and (not args.path_changes or args.step_interval_s < 1):
        parser.error('--step-interval-s requires --path-changes and a positive interval')
    if args.step_interval_s is None:
        args.step_interval_s = 5
    if args.probe_hz is not None and (not args.continuous_probing or not 1 <= args.probe_hz <= 1000):
        parser.error('--probe-hz requires --continuous-probing and a rate of 1..1000 Hz')
    if args.rounds_per_burst is None:
        args.rounds_per_burst = 2 if args.continuous_probing else 25
    if args.completion_budget_ms is None:
        args.completion_budget_ms = 25 if args.continuous_probing else 40
        if args.compare_two_probe:
            args.completion_budget_ms = 15
    if args.continuous_probing and args.completion_budget_ms not in (15, 25):
        parser.error('DISCO versus CloudEx-style comparisons use only 15 and 25 ms deadlines')
    if sys.platform != 'linux':
        parser.error('Run on the Ubuntu controller with SSH access to the allocation')
    max_updates = 5000 if args.compare_probe_cadences else 1000
    if not 1 <= args.updates <= max_updates or args.repeats < 1:
        parser.error(f'Use 1..{max_updates} updates per arm and at least one repeat')
    args.step_count = 0
    if args.compare_plan_policies and (not args.path_changes or args.access_headroom_ms is not None
            or args.quiet_baseline or args.reuse_fq or args.probe_freshness_ms < 1
            or not 0 < args.barrier_wait_ms < min(args.completion_budget_ms, 40)):
        parser.error('Plan comparison requires --path-changes, a positive freshness limit, and a wait below the deadline and update interval; use fresh DISCO arms only')
    if args.continuous_probing and ((not args.path_changes and not args.compare_probe_cadences) or args.compare_plan_policies or args.access_headroom_ms is not None
            or args.quiet_baseline or args.reuse_fq or args.completion_budget_ms < 1):
        parser.error('Continuous probing compares basic DISCO and adaptive hold-and-release only; use fresh path-change arms and a positive deadline')
    access = bool(args.access_headroom_ms or args.compare_plan_policies or args.continuous_probing)
    if args.access_headroom_ms is not None and (
            not 1 <= args.access_headroom_ms <= 500 or args.completion_budget_ms < 1 or
            args.quiet_baseline or args.reuse_fq):
        parser.error('Use 1..500 ms headroom, a positive completion budget, and two fresh access arms')
    if args.cross_traffic_mbps:
        if args.reuse_fq or args.updates < 25 or args.cross_traffic_mbps < 1:
            parser.error('Cross traffic needs a positive offered rate, fresh FQ runs and at least 25 updates')
        from pico_cross_traffic import simulator_files
        simulator_files(args.simulator)
    if args.path_changes:
        args.step_count = (args.updates * args.application_interval_ms - 2000) // (1000 * args.step_interval_s)
        if args.reuse_fq or args.step_count < 1:
            parser.error('Allow time for at least one path change and two further seconds of traffic')
        args.early_withdrawal = True
    inv = load_inventory(args.inventory)
    if set(inv['paths']) != {f'sink-{i}' for i in range(1, 17)} or 'source' not in inv['nodes']:
        parser.error('Expected one source, router-2 and sink-1 through sink-16')
    prefix = 'pico-steps-' if args.path_changes else 'pico-scale-'
    if args.cross_traffic_mbps:
        prefix = 'pico-cross-'
    if args.access_headroom_ms:
        prefix = 'pico-access-'
    if args.compare_plan_policies:
        prefix = 'pico-plan-policies-'
    if args.continuous_probing:
        prefix = 'pico-cadence-' if args.compare_probe_cadences else 'pico-continuous-'
    folder = args.output or ROOT / 'results' / (time.strftime(prefix+'%Y%m%d-%H%M%S-') + secrets.token_hex(3))
    state = dict(status='running', repeats=args.repeats, updates_per_arm=args.updates,
                 receivers=16, slow_receiver='sink-16', added_forward_delay_ms=args.path_skew_ms,
                 application_interval_ms=args.application_interval_ms, rounds_per_burst=args.rounds_per_burst, probe_rounds_per_second=args.probe_hz or 100,
                 hold_bucket_us=1000, source=args.source, arms=[], router_restored=False,
                 disco_batch_plan='local rtnetlink ACK before first send; skip if no fresh plan')
    state['grouped_priority_beacons'] = True
    state['batch_beacons'] = True
    if args.cross_traffic_mbps:
        state.update(cross_traffic_mbps=args.cross_traffic_mbps, tcp_payload_path=['sink-15','router-2','sink-1'],
                     simulator=str(args.simulator), simulator_inputs_sha256={
                         p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in simulator_files(args.simulator)})
    if args.path_changes:
        state.update(condition='repeated-path-change', step_count_per_arm=args.step_count, step_interval_s=args.step_interval_s,
                     changing_receiver='sink-1', sink1_delay_ms=[0,20], fixed_10ms_receiver='sink-16',
                     early_withdrawal=True, recovery_consecutive_updates=10)
        del state['slow_receiver']
    if args.quiet_baseline:
        if not (args.path_changes and args.cross_traffic_mbps):
            parser.error('--quiet-baseline requires path changes and cross traffic')
        from pico_load_comparison import check_baseline, compare
        check_baseline(args.quiet_baseline, state)
        state['quiet_baseline'] = str(args.quiet_baseline.resolve())
    if args.access_headroom_ms:
        state.update(access_headroom_ms=args.access_headroom_ms, completion_budget_ms=args.completion_budget_ms,
                     access_point='receiver application callback', baseline='fixed common deadline, stock FQ')
    if args.compare_plan_policies:
        state.update(disco_batch_plan='local rtnetlink ACK before first send', predictor_policy='weighted-holds-v1',
                     completion_budget_ms=args.completion_budget_ms, access_point='receiver application callback',
                     baseline='current DISCO', barrier_wait_ms=args.barrier_wait_ms,
                     probe_freshness_ms=args.probe_freshness_ms)
    if args.continuous_probing:
        state.update(probe_modes=['continuous'], completion_budget_ms=args.completion_budget_ms,
                     access_point='receiver application callback', baseline='adaptive CloudEx-style receiver release',
                     warmup_updates_per_arm=1000, ddp_window_updates=1000, ddp_step_us=5,
                     ddp_initial_headroom_ms=initial_release_ms(args.compare_two_probe, args.completion_budget_ms),
                     ddp_target_late_pct=1)
    if args.compare_probe_cadences:
        del state['rounds_per_burst'], state['probe_rounds_per_second']
        state.setdefault('condition', 'static-10ms')
        state.update(probe_modes=['continuous'] if args.compare_two_probe else ['burst', 'continuous'], probe_settings=cadences,
                     early_withdrawal=args.early_withdrawal)
    if args.compare_two_probe:
        state.update(weighted_recovery=True, disco_batch_plan='local rtnetlink ACK before first send; weighted recovery after skip')
        if burst_comparison:
            state.update(compare_burst_sizes=args.compare_burst_sizes, compare_burst_rounds=args.compare_burst_rounds,
                         probe_modes=['burst'], batch_beacons=False, weighted_recovery=False, probe_reply_bytes=28,
                         baseline='DISCO priority burst rounds' if args.compare_burst_rounds else 'DISCO burst request size',
                         disco_batch_plan='local rtnetlink ACK before first send; skip if no fresh plan')
            if args.compare_app_intervals:
                state.update(compare_app_intervals=True, baseline='DISCO application interval',
                             measured_duration_ms=args.updates*40, warmup_duration_ms=40000,
                             scoring_deadline_ms=40)
                for key in ('updates_per_arm','application_interval_ms','warmup_updates_per_arm'):
                    del state[key]
                if args.paired_recovery:
                    state.update(baseline='compact burst vs compact scheduled with weighted recovery',
                                 paired_recovery=True, weighted_recovery='scheduled arm only',
                                 grouped_priority_beacons='burst arm only', jitter_fraction=0.45)
                if args.equal_probe_budget:
                    state.update(equal_probe_budget=True, baseline='common vs per-path lead and weighted recovery',
                                 grouped_priority_beacons=False, weighted_recovery='B and D only')
                    if args.path_skew_ms != 10:
                        del state['fixed_10ms_receiver']
                        state.update(fixed_receiver='sink-16', sink1_delay_ms=[0, args.path_skew_ms+10])
                if args.stress_cloudex:
                    state.pop('fixed_10ms_receiver', None)
                    state.update(stress_cloudex=True, baseline='CloudEx-style adaptive receiver release',
                                 probe_modes=['scheduled', 'continuous'], grouped_priority_beacons=False,
                                 weighted_recovery='D only', fixed_receiver='sink-16',
                                 sink1_delay_ms=[0, args.path_skew_ms+10], sendmmsg=True,
                                 disco_batch_plan='per-path probes, measured plan or weighted recovery')
        if args.scheduled_probes:
            state.update(scheduled_probes=True, batch_beacons=False, grouped_priority_beacons=False,
                         scheduled_rounds_per_update=2, within_pair_gap_ms=10,
                         scheduled_probe_payload_bytes=28, scheduled_probe_ipv4_bytes=56,
                         probe_modes=['scheduled-pairs','continuous'])
            state['probe_settings'] = dict(state['probe_settings'], disco=dict(
                round_hz=50, rounds_per_report=2, label='RTT-scheduled priority pair every 40 ms'))
    if args.compare_adaptive_probes:
        state.update(disco_batch_plan='local rtnetlink ACK before first send', adaptive_policy='reserved-slots-weighted-recovery-v1',
                     probe_modes=['adaptive', 'continuous'],
                     condition='repeated-path-change' if args.path_changes else f'static-{args.path_skew_ms}ms')
        if args.path_changes:
            del state['fixed_10ms_receiver']
            state.update(fixed_receiver='sink-16', sink1_delay_ms=[0, args.path_skew_ms+10])
    reusable = prior_fq_runs(args.reuse_fq, inv, state) if args.reuse_fq else {}
    if args.resume_paired:
        previous = json.loads((args.resume_paired/'campaign.json').read_text())
        ignore = {'status','arms','router_restored','router_queue','error','continued_from'}
        if (previous['status'] not in ('failed','partial') or not previous['router_restored'] or
            {k:v for k,v in previous.items() if k not in ignore} != {k:v for k,v in state.items() if k not in ignore}):
            parser.error('Paired campaign settings or cleanup mismatch')
        for item in previous['arms']:
            if item['complete']:
                rep,arm = item['repeat'],item['arm']
                path = args.resume_paired/f'rep-{rep:02d}'/arm
                meta = json.loads((path/'run.json').read_text())
                if not (meta['status']=='complete' and meta['sink1_restored'] and meta['trace_verified']
                        and meta['topology']==inv and meta['expected_updates']==cadences[arm]['updates']
                        and (path/'application-access.csv').is_file()):
                    parser.error(f'Incomplete or incompatible paired arm {path}')
                reusable[rep,arm] = path
        state['continued_from'] = str(args.resume_paired)
    if args.resume_adaptive:
        reusable = prior_adaptive_runs(args.resume_adaptive, previous, inv, state)
        state['continued_from'] = str(args.resume_adaptive.resolve())
    folder.mkdir(parents=True, exist_ok=False)
    save(folder / 'source-sha256.json', source_hashes())
    print(f'Results: {folder}', flush=True)
    save(folder / 'campaign.json', state)
    complete = True
    def restored():
        state['router_restored'] = True

    try:
        with campaign_connections(inv), delayed_path(inv, 'sink-16', on_restored=restored, delay_ms=args.path_skew_ms) as queue:
            state['router_queue'] = queue
            for rep in range(1, args.repeats + 1):
                args.cross_seed = 41 + rep
                trial = folder / f'rep-{rep:02d}'
                trial.mkdir()
                baseline = 'hold-release' if args.access_headroom_ms else 'fq'
                arms = (baseline, 'disco') if rep % 2 else ('disco', baseline)
                if args.compare_plan_policies:
                    arms = ('disco', 'disco-barrier', 'disco-predictor')
                    offset = (rep-1) % len(arms)
                    arms = arms[offset:] + arms[:offset]
                if args.continuous_probing:
                    arms = ('disco-continuous','cloudex-continuous')
                    if rep % 2 == 0:
                        arms = arms[::-1]
                if args.compare_probe_cadences:
                    arms = tuple(cadences)
                    offset = (rep - 1) % len(arms)
                    arms = arms[offset:] + arms[:offset]
                    if args.paired_recovery:
                        arms = tuple(cadences) if rep % 2 else tuple(reversed(cadences))
                for arm in arms:
                    result = dict(repeat=rep, arm=arm)
                    if (rep,arm) in reusable:
                        source_arm = reusable[rep,arm]
                        print(f'Reusing completed {arm} repeat {rep} from {source_arm}', flush=True)
                        shutil.copytree(source_arm, trial/arm, copy_function=shutil.copyfile)
                        result['copied_from'] = str(source_arm.resolve())
                        ok = True
                    else:
                        arm_args = argparse.Namespace(**vars(args))
                        arm_updates = args.updates
                        if args.compare_probe_cadences:
                            arm_args.probe_hz = cadences[arm]['round_hz']
                            arm_args.rounds_per_burst = cadences[arm]['rounds_per_report']
                            if args.compare_burst_rounds or args.compare_app_intervals:
                                arm_args.burst_request_bytes = 20
                            if args.compare_app_intervals:
                                arm_args.application_interval_ms = cadences[arm]['interval_ms']
                                arm_args.warmup_updates = cadences[arm]['warmup_updates']
                                arm_updates = cadences[arm]['updates']
                            if args.paired_recovery:
                                arm_args.scheduled_probes = cadences[arm]['design'] == 'scheduled'
                                arm_args.app_jitter_seed = 73000+rep if cadences[arm]['pattern']=='jitter' else None
                            if args.equal_probe_budget:
                                arm_args.scheduled_probes = True
                                arm_args.per_path_offsets = cadences[arm]['per_path_offsets']
                                arm_args.weighted_recovery = cadences[arm]['weighted_recovery']
                            if args.stress_cloudex:
                                arm_args.burst_request_bytes = 20 if arm == 'D' else None
                                arm_args.weighted_recovery = arm == 'D'
                                arm_args.per_path_offsets = arm == 'D'
                        print(f'Repeat {rep}/{args.repeats}, {arm}, {arm_updates} updates', flush=True)
                        ok = run_arm(arm_args, inv, trial / arm, arm, static_updates=arm_updates)
                    state['arms'].append(dict(result, complete=ok))
                    save(folder / 'campaign.json', state)
                    complete = complete and ok
                if access:
                    from pico_access_metrics import summarize_access
                    summarize_access(folder)
                else:
                    summarize(folder)
                if args.path_changes and not access:
                    from pico_step_metrics import summarize_steps
                    summarize_steps(folder)
        state['status'] = 'complete' if complete else 'partial'
    except BaseException as exc:
        state.update(status='failed', error=str(exc))
        raise
    finally:
        save(folder / 'campaign.json', state)
    output_csv = 'access-comparison.csv' if access else 'comparison.csv'
    if args.continuous_probing:
        output_csv = 'access-15-25ms.csv'
    if args.compare_burst_sizes:
        output_csv = 'burst-size-access.csv'
    if args.compare_burst_rounds:
        output_csv = 'burst-rounds-access.csv'
    if args.compare_app_intervals:
        output_csv = 'app-interval-access.csv'
    if args.equal_probe_budget and complete:
        from analyze_paired_recovery import analyze
        analyze(folder)
        output_csv = 'equal-budget-summary.csv'
    print(f"{state['status']}: {folder / output_csv}", flush=True)
    if args.quiet_baseline:
        compare(args.quiet_baseline, folder)
        print(f"Quiet versus loaded: {folder / 'quiet-vs-loaded.csv'}", flush=True)
    if (folder / 'arrival-gap-cdf.svg').exists():
        print(folder / 'arrival-gap-cdf.svg', flush=True)
    return 0 if complete else 2


if __name__ == '__main__':
    raise SystemExit(main())
