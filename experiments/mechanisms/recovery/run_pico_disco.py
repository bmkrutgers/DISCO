"""Run paired PICO-fed DISCO and uncompensated traffic on the three-sink Emulab allocation."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import ExitStack
import csv
import ipaddress
import json
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import time

from mode2_metrics import distribution
from disco_udp import PORT as DATA_PORT, initial_release_ms
from pico_report_transfer import receive_file
from pico_recovery import PHASE_TRIGGER, phase_placement, settled_holds

from experiments.layout import ROOT, source_file
PICO = ROOT / 'pico-xdp-emulab' / 'pico-beacon-stub'
sys.path.insert(0, str(PICO))
from run_pico import STANDALONE, load_inventory, preflight
from run_stub import running_stub, ssh

ROLES = ['sink-1', 'sink-2', 'sink-3']
BOOT = """
import json, os, sys, tempfile
from pathlib import Path
cfg = json.loads(sys.stdin.readline())
with tempfile.TemporaryDirectory(prefix='disco-pico-') as folder:
    os.chdir(folder)
    for name, content in cfg.pop('files').items():
        Path(name).write_text(content)
    sys.path.insert(0, folder)
    from pico_disco_worker import main
    main(cfg)
"""


def start(stack, cfg, role, worker, files, out):
    lifetime = 3600 if 'static_updates' in cfg else 600
    command = f'exec sudo -n env SSH_CONNECTION="$SSH_CONNECTION" timeout -k 10 {lifetime} python3 -u -c '
    log = stack.enter_context((out / (worker + '-' + role + '.log')).open('w'))
    argv = ssh(cfg['nodes'], cfg['user'], role, command + shlex.quote(BOOT))
    if 'static_updates' in cfg:
        argv.insert(1, '-C')
    proc = subprocess.Popen(argv,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True,
                            encoding='utf-8', bufsize=1)
    proc.worker_log = Path(log.name)
    def close():
        try:
            proc.stdin.close()
        except BrokenPipeError:
            pass
        # On abort, release both pipes so the remote worker sees the disconnect.
        proc.stdout.close()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=5)
    stack.callback(close)
    paths = [source_file('pico_disco_worker.py'), source_file('pico_report_transfer.py'), *files]
    settings = dict(cfg, worker=worker, role=role, files={p.name:p.read_text(encoding='utf-8') for p in paths})
    send(proc, json.dumps(settings))
    return proc


def send(proc, line):
    proc.stdin.write(line + '\n')
    proc.stdin.flush()


def read(proc, expected=None):
    # Remote timeout and SSH keepalives also bound lost workers.
    line = proc.stdout.readline()
    if not line:
        tail = proc.worker_log.read_text(encoding='utf-8', errors='replace').splitlines()[-8:]
        raise RuntimeError(f'Worker exited while waiting for {expected or "source event"}. '
                           f'{proc.worker_log}:\n' + '\n'.join(tail))
    result = json.loads(line)
    if expected and result['kind'] != expected:
        raise RuntimeError(f'Expected {expected}, got {result["kind"]}')
    return result


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2) + '\n', encoding='utf-8')


def start_receivers(stack, cfg, roles, out):
    files = [source_file('disco_udp.py'), source_file('run_local.py')]
    order = list(roles)
    # All copies share one destination port. Keep each successful bind open
    # until every sink has accepted that port, then install the XDP stubs.
    for port in range(DATA_PORT, DATA_PORT + 100):
        cfg['data_port'] = port
        clients = {}
        with ExitStack() as attempt:
            for role in order:
                proc = start(attempt, cfg, role, 'receiver', files, out)
                ready = read(proc)
                if ready['kind'] == 'port_busy' and (ready['role'], ready['port']) == (role, port):
                    print(f'{role}: UDP {port} is in use; trying {port+1}', flush=True)
                    order = [role, *(other for other in roles if other != role)]
                    break
                if ready['kind'] != 'listening':
                    raise RuntimeError(f"{role}: unexpected receiver response {ready}")
                clients[role] = proc
            else:
                stack.enter_context(attempt.pop_all())
                return [clients[role] for role in roles]
    raise RuntimeError(f'No common receiver UDP port available in {DATA_PORT}..{DATA_PORT+99}')


def collect_static(out, src, clients, cfg, finish_cross=None):
    done = read(src, 'traffic_done')
    # Release every capture before draining any large source or receiver file.
    for client in clients:
        send(client, 'finish')
    if finish_cross:
        finish_cross()
    for i, client in enumerate(clients):
        capture = read(client, 'capture')
        receive_file(client.stdout, out/f'client{i}.csv')
        save(out/f'client{i}.capture.json', capture['metadata'])
        if client.wait(timeout=15):
            raise RuntimeError(f'Receiver {i} cleanup failed')

    result = read(src, 'data')
    files = result['files']
    required = {'observations.jsonl', 'manifest.csv', 'receipts.csv'}
    if cfg.get('warmup_updates'):
        required.update(('warmup-manifest.csv','warmup-receipts.csv'))
    if cfg['arm'] == 'disco' and not cfg.get('suite_control',{}).get('cpu_trace_off'):
        required.add('dequeue.log')
    if cfg.get('batch_beacons'):
        required.add('manifest-beacon-replies.csv')
        if cfg.get('warmup_updates'):
            required.add('warmup-manifest-beacon-replies.csv')
    allowed = required | ({'verified.csv'} if cfg['arm'] == 'disco' else set())
    if cfg['arm'] == 'disco' and result['verified']:
        required.add('verified.csv')
    if len(files) != len(set(files)) or not required <= set(files) <= allowed:
        raise RuntimeError(f'Unexpected static report files: {files}')
    for name in files:
        receive_file(src.stdout, out/name)
    events = []
    probe_times = defaultdict(list)
    probe_replies = Counter()
    offered_rounds, replied_rounds = set(), set()
    with (out/'observations.jsonl').open(encoding='utf-8') as stream:
        for line in stream:
            event = json.loads(line)
            if event['session'] != cfg['session'] or event['burst'] != len(events):
                raise RuntimeError('Unexpected PICO session or burst in export')
            samples = event.pop('samples')
            if cfg.get('grouped_priority_beacons'):
                offered_rounds.update(r['seq'] for r in samples)
                replied_rounds.update(r['seq'] for r in samples if 'reply_router_ns' in r)
            if cfg.get('measure_cadence'):
                for row in samples:
                    probe_times[row['sink']].append(row['tx_router_ns'])
                    probe_replies[row['sink']] += 'reply_router_ns' in row
            events.append(event)
    if not events or len(events) != done['bursts']:
        raise RuntimeError('Incomplete PICO burst archive')
    if cfg.get('grouped_priority_beacons'):
        result['beacon_egress'] = verify_beacon_rounds(out/'dequeue.log', len(clients), offered_rounds, replied_rounds)
    if probe_times:
        save_cadence(out, probe_times, probe_replies, scheduled=cfg.get('scheduled_probes',False))
        if cfg.get('report_timeout_ms'):
            with (out/'manifest.csv').open() as stream:
                created = [int(row['created_mono_ns']) for row in csv.DictReader(stream)
                           if row['receiver']=='0']
            start = created[0]
            end = created[-1] + cfg['application_interval_ms'] * 1_000_000
            attempts = {role:sum(start <= t < end for t in times) for role,times in probe_times.items()}
            background_rate = sum(attempts.values())*1e9/((end-start)*len(attempts))
            paired_offers = len(created) if cfg.get('batch_beacons') else 0
            save(out/'measured-probe-budget.json', dict(start_ns=start, end_ns=end,
                 periodic_attempts=attempts, batch_attempts_per_receiver=paired_offers,
                 attempts={role:n+paired_offers for role,n in attempts.items()},
                 periodic_beacons_per_second_per_receiver=background_rate,
                 beacons_per_second_per_receiver=background_rate + paired_offers*1e9/(end-start)))
    print(f"{cfg['arm']}: collected {len(events)} bursts and {len(clients)} receiver captures", flush=True)
    return result, events


def verify_beacon_rounds(path, receivers, offered, replied):
    rounds, data = {}, []
    with path.open() as stream:
        for line in stream:
            fields = dict(word.split('=', 1) for word in line.split() if '=' in word)
            if 'probe_round' in fields:
                seq = int(fields['probe_round'])
                first, last = int(fields['first_ns']), int(fields['last_ns'])
                if seq in rounds or int(fields['receivers']) != receivers or first > last:
                    raise ValueError(f'Invalid beacon round trace at sequence {seq}')
                rounds[seq] = first, last
            elif 'dequeue_ns' in fields:
                data.append(int(fields['dequeue_ns']))
    if not rounds or replied - rounds.keys():
        raise ValueError('Missing beacon dequeue evidence')
    data.sort()
    previous_end = -1
    for first,last in sorted(rounds.values()):
        i = bisect_right(data, first)
        if first < previous_end or (i < len(data) and data[i] < last):
            raise ValueError('Interleaved dequeue within a beacon round')
        previous_end = last
    completed = offered & rounds.keys()
    return dict(reported_rounds=len(offered), dequeued_rounds=len(completed),
                missing_rounds=len(offered)-len(completed),
                max_dequeue_span_us=max(((rounds[n][1]-rounds[n][0])/1000 for n in completed), default=None))


def save_cadence(out, probe_times, probe_replies, *, scheduled=False):
    with (out/'probe-cadence.csv').open('w',newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(('receiver','beacons_attempted','replies','attempts_per_second','median_gap_ms',
                         'p99_gap_ms','max_gap_ms'))
        from math import ceil
        from statistics import median
        for role,times in probe_times.items():
            # Independent RTT offsets can interleave adjacent scheduled pairs.
            if scheduled:
                times = sorted(times)
            gaps = sorted((b-a)/1e6 for a,b in zip(times,times[1:]))
            if gaps and gaps[0] <= 0:
                raise ValueError(f'Nonmonotonic probe log for {role}')
            rate = (len(times)-1)*1e9/(times[-1]-times[0]) if gaps else None
            writer.writerow((role,len(times),probe_replies[role],rate,median(gaps) if gaps else None,
                             gaps[ceil(.99*len(gaps))-1] if gaps else None, max(gaps) if gaps else None))


def arrival_interval(row, samples):
    if not row['rx_mono_low_ns'] or not row['rx_mono_high_ns']:
        return None
    low, high = int(row['rx_mono_low_ns']), int(row['rx_mono_high_ns'])
    for a, b in zip(samples, samples[1:]):
        if a and b and a['t3'] <= low <= high <= b['t2']:
            if max(a['low'], b['low']) > min(a['high'], b['high']):
                return None
            return low - max(a['high'], b['high']), high - min(a['low'], b['low'])
    return None


def map_router_change(marker, clocks):
    """Bracket the netem change on the same monotonic clock as source probes."""
    a, b = clocks['clock_before'], clocks['clock_after']
    start, end = marker['start_ns'], marker['end_ns']
    if not a['t3'] <= start <= end <= b['t2']:
        raise ValueError('Clock exchanges do not bracket the router change')
    if max(a['low'], b['low']) > min(a['high'], b['high']):
        raise ValueError('Source/router clock offset intervals are disjoint')
    return dict(before_ns=start - max(a['high'], b['high']),
                after_ns=end - min(a['low'], b['low']))


def change_timing(events, change, switch_burst):
    lo, hi = change['before_ns'], change['after_ns']
    probes = sorted(row['tx_router_ns'] for e in events for row in e['samples']
                    if row['sink'] == 'sink-1')
    previous = max((t for t in probes if t < lo), default=None)
    following = next((t for t in probes if t > hi), None)
    inside = [t for t in probes if lo <= t <= hi]
    largest_gap = None
    if previous is not None and following is not None:
        times = [previous, *inside, following]
        largest_gap = max(b-a for a,b in zip(times, times[1:])) / 1e6

    def latency(t):
        return [(t-hi)/1e6, (t-lo)/1e6]

    withdrawals = [dict(burst=e['burst']+1, latency_ms=latency(e['withdrawal']['withdrawn_source_ns']))
                   for e in events if 'withdrawn_source_ns' in e.get('withdrawal', {})]
    recovery = next((latency(e['published_source_ns']) for e in events if e['burst']+1 == switch_burst), None)
    return dict(change_window_ms=(hi-lo)/1e6, sink1_probe_tx_in_window=len(inside),
                max_sink1_tx_gap_across_window_ms=largest_gap, withdrawals=withdrawals,
                new_reference_latency_ms=recovery)


def score(out, events, change, *, continuous=False, upper_samples=None):
    phases = defaultdict(list)
    lower, upper = defaultdict(list), defaultdict(list)
    counts = Counter()
    coverage = Counter()
    decision_counts = Counter()
    decision_upper = defaultdict(list)
    references = defaultdict(set)
    old_after = old_inside = 0
    # A live forecast can switch during the uncertainty window of the change.
    earliest_switch = change['before_ns'] if continuous else change['after_ns']
    switch = next((e for e in events if e['published_source_ns'] >= earliest_switch
                   and e['forecast'] and e['forecast']['reference'] == 'sink-1'
                   and e['forecast']['expires_router_ns'] >= e['published_source_ns']), None)
    arrivals = {}
    for idx in range(3):
        clocks = [e[key][ROLES[idx]] for e in events for key in ('clock_before', 'clock_after')]
        with (out / f'client{idx}.csv').open() as stream:
            for row in csv.DictReader(stream):
                key = (int(row['coflow_id']), int(row['message_id']), idx, int(row['packet_index']))
                if int(row['receiver']) != idx or row['timestamp_source'] != 'kernel_rx':
                    raise ValueError('Unexpected receiver identity or timestamp')
                stamp = int(row['client_rx_ns'])
                if key not in arrivals or stamp < arrivals[key][0]:
                    arrivals[key] = stamp, arrival_interval(row, clocks)
    with (out / 'manifest.csv').open() as stream:
        for row in csv.DictReader(stream):
            if int(row['receiver']) != 0:
                continue
            t = int(row['decision_ns'])
            if t < events[0]['published_source_ns']:
                phase = 'warmup'
            elif t < change['before_ns']:
                phase = 'before'
            elif t <= change['after_ns']:
                phase = 'change_command'
            elif switch is None or t < switch['published_source_ns']:
                phase = 'transition'
            else:
                phase = 'after'
            counts[phase] += 1
            coverage[row['pico_status']] += 1
            decision_key = (phase, row['pico_status'])
            decision_counts[decision_key] += 1
            if row['pico_status'] == 'ready':
                references[phase].add(int(row['reference_receiver']))
                if int(row['reference_receiver']) == 2:
                    old_after += t > change['after_ns']
                    old_inside += change['before_ns'] <= t <= change['after_ns']
            prefix = (int(row['coflow_id']), int(row['message_id']))
            # This experiment sends one data packet per receiver per update.
            ts = [arrivals.get((*prefix, i, 0)) for i in range(3)]
            if None not in ts:
                raw = [item[0] for item in ts]
                phases[phase].append((max(raw) - min(raw)) / 1e6)
                bounds = [item[1] for item in ts]
                if all(bounds):
                    pairs = [(a, b) for i, a in enumerate(bounds) for j, b in enumerate(bounds) if i != j]
                    lower[phase].append(max(0, max(a[0] - b[1] for a,b in pairs)) / 1e6)
                    upper[phase].append(max(a[1] - b[0] for a,b in pairs) / 1e6)
                    decision_upper[decision_key].append(upper[phase][-1])
    if upper_samples is not None:
        upper_samples.update(upper)
    decisions_by_phase = defaultdict(dict)
    for (phase, status), count in decision_counts.items():
        decisions_by_phase[phase][status] = dict(
            sent=count, skew_upper_ms=distribution(decision_upper[phase, status]))
    return dict(first_new_reference_burst=switch['burst'] + 1 if switch else None,
                old_reference_after_step=old_after, old_reference_inside_step_bracket=old_inside,
                decisions=dict(coverage), before_and_after_used=2 in references['before'] and 0 in references['after'],
                clock_basis='kernel RX timestamps; bounded subset uses bracketing sink/source clock-offset envelopes',
                by_send_phase={p:dict(sent=n, complete=len(phases[p]),
                                      by_pico_status=decisions_by_phase[p],
                                      raw_rx_skew_ms=distribution(phases[p]),
                                      skew_lower_ms=distribution(lower[p]), skew_upper_ms=distribution(upper[p]))
                               for p, n in counts.items()})


def run_arm(args, inv, out, arm, phase=None, *, static_updates=None):
    out.mkdir()
    arm_name = arm
    burst_size = {'disco-burst-20':20, 'disco-burst-28':28}.get(arm, getattr(args, 'burst_request_bytes', None))
    if burst_size:
        arm = 'disco'
    adaptive_probes = arm == 'disco-adaptive'
    if adaptive_probes:
        arm = 'disco-continuous'
    continuous_probing = arm.endswith('-continuous')
    if continuous_probing:
        arm = arm[:-len('-continuous')]
    if burst_size and getattr(args, 'scheduled_probes', False):
        continuous_probing = True
    adaptive_release = arm == 'cloudex'
    if adaptive_release:
        arm = 'hold-release'
    policy_arm = arm
    if arm in ('disco-barrier', 'disco-predictor'):
        arm = 'disco'
    nodes, branches = inv['nodes'], inv['paths']
    session = secrets.token_hex(16)
    static = static_updates is not None
    warmup = continuous_probing or getattr(args, 'compare_probe_cadences', False)
    if static and arm == 'disco' and not burst_size and (getattr(args, 'compare_two_probe', False)
                                      or not getattr(args, 'compare_probe_cadences', False)):
        continuous_probing = True
    roles = sorted(branches, key=lambda r: int(r.split('-')[1])) if static else ROLES
    cfg = dict(nodes=nodes, user=args.user or inv['user'], source=args.source, gateway=args.gateway,
               branches=branches, roles=roles, arm=arm, session=session,
               bursts=40 if args.short_bursts else 10, rounds=25 if args.short_bursts else 100,
               hz=100, max_age_ms=1000, early_withdrawal=args.early_withdrawal,
               continuous_change=args.continuous_change, grouped_priority_beacons=arm == 'disco',
               batch_beacons=arm == 'disco', paths={})
    if static:
        cfg.update(application_interval_ms=getattr(args, 'application_interval_ms', 40),
                   adaptive_probes=adaptive_probes)
        skew = getattr(args, 'path_skew_ms', 10)
        if getattr(args, 'compare_adaptive_probes', False):
            cfg['report_timeout_ms'] = min(900, 150 + 2*skew)
        rounds = getattr(args, 'rounds_per_burst', cfg['rounds'])
        # Keep the same probe-round budget as the 25-round campaign. The sender
        # still stops collection after its final update and receipt drain.
        if warmup:
            cfg.update(warmup_updates=getattr(args, 'warmup_updates', 1000), adaptive_release=adaptive_release)
        budget = 25 * (16 + (static_updates + cfg.get('warmup_updates', 0)) // 5)
        if continuous_probing:
            cfg['hz'] = getattr(args, 'probe_hz', None) or 100
            duration_ms = (static_updates + cfg.get('warmup_updates', 0)) * cfg['application_interval_ms'] + 12_000
            budget = (duration_ms * cfg['hz'] + 999) // 1000
        cfg.update(static_updates=static_updates, rounds=rounds, bursts=(budget + rounds - 1) // rounds)
    steps = getattr(args, 'step_count', 0)
    if steps:
        cfg.update(step_count=steps, step_interval_s=getattr(args, 'step_interval_s', 5),
                   step_delay_ms=getattr(args, 'path_skew_ms', 10) + 10)
    cross = getattr(args, 'cross_traffic_mbps', 0)
    if cross:
        cfg.update(cross_mbps=cross, cross_seed=args.cross_seed)
    access_ms = getattr(args, 'access_headroom_ms', 0)
    access = bool(access_ms or getattr(args, 'compare_plan_policies', False) or getattr(args, 'continuous_probing', False))
    cfg['continuous_probing'] = continuous_probing
    cfg['measure_cadence'] = getattr(args, 'continuous_probing', False)
    cfg['access_capture'] = access
    cfg['observe_all'] = getattr(args,'observe_all',False)
    cfg['rtt_divisor'] = getattr(args,'rtt_divisor',None)
    if hasattr(args,'suite_control'):
        cfg['suite_control'] = args.suite_control
    if getattr(args, 'compare_two_probe', False):
        cfg['observe_sink'] = 'sink-1'
        if arm == 'disco':
            cfg['weighted_recovery'] = not burst_size
            if getattr(args, 'scheduled_probes', False):
                cfg.update(scheduled_probes=True, grouped_priority_beacons=False, batch_beacons=False, sendmmsg=True)
    if policy_arm != arm:
        cfg['plan_policy'] = policy_arm
        if policy_arm == 'disco-barrier':
            cfg.update(barrier_wait_ms=args.barrier_wait_ms, probe_freshness_ms=args.probe_freshness_ms)
    if burst_size:
        cfg.update(burst_request_bytes=burst_size, batch_beacons=False)
    if getattr(args,'paired_recovery',False):
        cfg.update(paired_recovery=True, app_jitter_seed=args.app_jitter_seed,
                   weighted_recovery=getattr(args,'weighted_recovery',bool(cfg.get('scheduled_probes'))))
        if getattr(args,'equal_probe_budget',False) or getattr(args,'stress_cloudex',False):
            cfg['per_path_offsets'] = args.per_path_offsets
        if getattr(args,'stress_cloudex',False):
            cfg['sendmmsg'] = True
    if access_ms:
        cfg['access_headroom_ms'] = access_ms
    if adaptive_release:
        cfg['access_headroom_ms'] = initial_release_ms(getattr(args, 'compare_two_probe', False),
                                                      getattr(args, 'completion_budget_ms', None))
    if phase:
        target_burst = cfg['bursts'] // 2 + 1
        cfg['trigger_seq'] = (target_burst-1) * cfg['rounds'] + PHASE_TRIGGER[phase]
    meta = dict(status='starting', session=session, arm=arm_name, topology=inv, source_ip=args.source,
                source_gateway=args.gateway, measurement_host='source', restoration_verified=False,
                bursts=cfg['bursts'], rounds=cfg['rounds'], hz=cfg['hz'], max_age_ms=cfg['max_age_ms'],
                early_withdrawal=cfg['early_withdrawal'], continuous_change=cfg['continuous_change'],
                continuous_probing=continuous_probing, grouped_priority_beacons=arm == 'disco', batch_beacons=cfg['batch_beacons'])
    if phase:
        meta.update(requested_phase=phase, target_burst=target_burst, trigger_seq=cfg['trigger_seq'])
    if static:
        meta.update(condition=f'static-{skew}ms', expected_updates=static_updates, roles=roles,
                    qdisc_kind='fq' if arm=='hold-release' else arm, interval_ms=cfg['application_interval_ms'],
                    adaptive_probes=adaptive_probes, slow_receiver='sink-16')
        if cfg['observe_all']:
            meta.update(condition=args.path_condition, rtt_divisor=cfg['rtt_divisor'], observe_all=True)
        if access:
            meta.update(access_headroom_ms=cfg.get('access_headroom_ms',0), completion_budget_ms=args.completion_budget_ms)
        if cfg.get('warmup_updates'):
            meta.update(warmup_updates=cfg['warmup_updates'], adaptive_release=adaptive_release)
        if cfg.get('plan_policy'):
            meta['plan_policy'] = policy_arm
            if policy_arm == 'disco-barrier':
                meta.update(barrier_wait_ms=args.barrier_wait_ms, probe_freshness_ms=args.probe_freshness_ms)
            else:
                meta['predictor_policy'] = 'weighted-holds-v1'
        if adaptive_probes:
            meta['adaptive_policy'] = 'reserved-slots-weighted-recovery-v1'
        if cfg.get('weighted_recovery'):
            meta['weighted_recovery'] = True
        if burst_size:
            meta.update(burst_request_bytes=burst_size, probe_reply_bytes=28, weighted_recovery=False)
        if cfg.get('scheduled_probes'):
            meta.update(scheduled_probes=True, grouped_priority_beacons=False, sendmmsg=cfg['sendmmsg'])
        if cfg.get('paired_recovery'):
            meta.update(weighted_recovery=cfg['weighted_recovery'], app_jitter_seed=cfg['app_jitter_seed'])
        if getattr(args,'stress_cloudex',False):
            meta['sendmmsg'] = cfg['sendmmsg']
        if 'per_path_offsets' in cfg:
            meta['per_path_offsets'] = cfg['per_path_offsets']
        meta['burst_limit'] = meta.pop('bursts')
        del meta['restoration_verified']  # Shared path queue is restored by the campaign.
        if steps:
            meta.update(condition='repeated-path-change', step_count=steps, sink1_restored=False)
            meta['initial_slow_receiver'] = meta.pop('slow_receiver')
    try:
        with ExitStack() as stack:
            for role in ['source', 'router-2', *roles]:
                addresses = ([args.source] if role == 'source' else
                             [args.gateway, *(p['router_ip'] for p in branches.values())] if role == 'router-2'
                             else [branches[role]['sink_ip']])
                meta.setdefault('preflight', {})[role] = preflight(
                    nodes, cfg['user'], role, addresses, inv.get('host_aliases', {}).get(role, []))
            save(out/'run.json', meta)
            if not static:
                changer = start(stack, cfg, 'router-2', 'changer', [PICO/'inversion.py', PICO/'router.py'], out)
                ready = read(changer, 'ready')
                if args.continuous_change:
                    cfg['clock_peer'] = ready['clock_peer']
            bpf = (PICO/'beacon.h').read_text() + '\n' + (PICO/'ingress.c').read_text()
            if burst_size == 20:
                bpf = '#define PICO_COMPACT_REQUEST 1\n' + bpf
            stub_cmd = ('set -- $SSH_CONNECTION; exec sudo -n /usr/bin/python3 -u -c ' +
                        shlex.quote((PICO/'stub.py').read_text()) + ' "$3" ' + shlex.quote(bpf))
            clients = start_receivers(stack, cfg, roles, out)
            meta['data_port'] = cfg['data_port']
            save(out/'run.json', meta)
            for role in roles:
                sink = branches[role]['sink_ip']
                settings = dict(session=session, mode='generic', router=args.source, sink=sink)
                ready = stack.enter_context(running_stub(ssh(nodes, cfg['user'], role, stub_cmd),
                                            settings, out / (role + '-xdp.log')))
                cfg['paths'][role] = dict(router=args.source, sink=sink, **ready)
                if arm == 'disco':
                    cfg['paths'][role]['priority_slot'] = roles.index(role)
                if static:
                    print(f"{arm} {role}: kernel capture and XDP ready", flush=True)
            files = [source_file(f) for f in ('disco_udp.py','disco_batch.py','run_sender.py','cross_traffic.py','run_local.py',
                                      'sch_disco.c','disco_calendar.h','disco_beacons.h','Makefile')]
            files += [PICO/'router.py', PICO/'service.py', STANDALONE/'pico.py', STANDALONE/'disco_holds.py']
            if cfg['batch_beacons']:
                files.append(source_file('pico_batch_beacons.py'))
            if continuous_probing:
                files.append(PICO/'continuous.py')
            if cfg.get('sendmmsg'):
                files.append(source_file('disco_sendmmsg.py'))
            if cfg.get('scheduled_probes'):
                files.append(source_file('pico_scheduled_probes.py'))
            if adaptive_probes:
                files.append(source_file('pico_adaptive_probes.py'))
            if cfg.get('plan_policy') or adaptive_probes or cfg.get('weighted_recovery'):
                files.append(source_file('pico_change_predictor.py'))
            if 'suite_control' in cfg:
                files.append(source_file('pico_path_steps.py'))
            if steps:
                files.append(source_file('pico_path_steps.py'))
                step_router = start(stack, cfg, 'router-2', 'steps', [source_file('pico_path_steps.py')], out)
                cfg['step_peer'] = read(step_router, 'ready')['step_peer']
            finish_cross = None
            if cross:
                from pico_cross_traffic import simulator_files, score_load
                helpers = [source_file(name) for name in ('pico_cross_traffic.py', 'cross_traffic.py', 'run_local.py')]
                router = start(stack, cfg, 'router-2', 'cross', helpers, out)
                traffic = dict(offered_mbps=cross, seed=cfg['cross_seed'], router=read(router, 'route'))
                if router.wait(timeout=15):
                    raise RuntimeError('Failed to verify router-2 cross-traffic path')
                payload = helpers + simulator_files(args.simulator)
                server = start(stack, cfg, 'sink-15', 'cross', payload, out)
                traffic['server'] = read(server, 'listening')['route']
                consumer = start(stack, cfg, 'sink-1', 'cross', payload, out)
                traffic['client'] = read(consumer, 'ready')['route']
                def finish_cross():
                    send(consumer, 'finish')
                    traffic['samples'] = read(consumer, 'stopped')['samples']
                    send(server, 'finish')
                    read(server, 'stopped')
                    if consumer.wait(timeout=15) or server.wait(timeout=15):
                        raise RuntimeError('Cross-traffic workers failed to finish')
            src = start(stack, cfg, 'source', 'source', files, out)
            if static:
                if getattr(args,'suite_begin_tcp',None):
                    read(src,'warmup_ready')
                    args.suite_begin_tcp()
                    send(src,'traffic_loaded')
                if cross:
                    read(src, 'cross_start')
                    send(consumer, 'go')
                    read(consumer, 'loaded')
                    send(src, 'cross_ready')
                print(f'{arm}: collecting on the source; burst reports follow after traffic ends', flush=True)
                result, events = collect_static(out, src, clients, cfg, finish_cross)
                if cross:
                    traffic.update(score_load(out, traffic.pop('samples')))
                    meta['cross_traffic'] = traffic
                    save(out/'cross-traffic.json', traffic)
                    print(f"{arm}: sink-1 received {traffic['achieved_mbps']:.2f} Mbps of simulator TCP traffic", flush=True)
            else:
                events = []
                with (out/'observations.jsonl').open('x', buffering=1) as stream:
                    while True:
                        result = read(src)
                        kind = result['kind']
                        if kind == 'data':
                            break
                        if kind == 'invert':
                            if args.continuous_change:
                                raise RuntimeError('Unexpected source change request in continuous mode')
                            send(changer, 'invert')
                            meta['delay_change'] = read(changer, 'changed')['marker']
                            send(src, 'changed')
                        elif kind == 'burst':
                            e = result['event']
                            if e['session'] != session or e['burst'] != len(events):
                                raise RuntimeError('Unexpected PICO session or burst')
                            events.append(e)
                            if args.continuous_change and len(events) == cfg['bursts'] // 2:
                                v = e['forecast']
                                if not v or v['reference'] != 'sink-3' or e['published_source_ns'] > v['expires_router_ns']:
                                    raise RuntimeError('Expected a fresh sink-3 baseline before inversion')
                                # The router replies on its own pipe. Keep draining source events.
                                if not phase:
                                    send(changer, 'invert')
                            stream.write(json.dumps(e) + '\n')
                            if 'withdrawn_source_ns' in e.get('withdrawal', {}):
                                w = e['withdrawal']
                                print(f"{arm} withdrew version {w['version']}: {w['sink']} exceeded "
                                      f"{w['reference']} in rounds {w['sequences']}", flush=True)
                            print(arm, 'burst', len(events), 'reference',
                                  e['forecast']['reference'] if e['forecast'] else None, flush=True)
                        else:
                            raise RuntimeError(f'Unexpected source event {kind}')
                for name, data in result['artifacts'].items():
                    if name not in ('manifest.csv','receipts.csv','dequeue.log','verified.csv','manifest-beacon-replies.csv'):
                        raise RuntimeError('Unexpected artifact name')
                    (out/name).write_text(data, encoding='utf-8')
            (out/'qdisc.txt').write_text(result['qdisc'])
            meta.update(change_source_ns=result['change'], source_interface=result['interface'],
                        trace_verified=result['verified'] if arm == 'disco' else None)
            if 'beacon_egress' in result:
                meta['beacon_egress'] = result['beacon_egress']
            if cfg.get('scheduled_probes') and not cfg.get('suite_control',{}).get('cpu_trace_off'):
                from score_scheduled_probes import score as score_scheduled
                meta['scheduled_probe_timing'] = score_scheduled(out, roles)
            if cfg['batch_beacons']:
                from pico_batch_beacons import batch_timing
                meta['batch_beacon_timing'] = batch_timing(out, len(roles))
                timing = meta['batch_beacon_timing']
                print(f"{arm} batch creation to last beacon dequeue (us): {timing['creation_to_last_beacon_us']}", flush=True)
                print(f"{arm} plan start minus last beacon dequeue (us): {timing['plan_start_minus_last_beacon_us']}", flush=True)
                print(f"{arm} kernel batch scheduling minus last beacon dequeue (us): {timing['app_ready_minus_last_beacon_us']}", flush=True)
                print(f"{arm} last beacon to first app dequeue (us): {timing['last_beacon_to_first_app_dequeue_us']}", flush=True)
            if steps:
                send(step_router, 'restore')
                restored = read(step_router, 'restored')
                if restored['changes'] != steps or step_router.wait(timeout=15):
                    raise RuntimeError('Step router failed to finish')
                meta['sink1_restored'] = True
                meta['router_steps'] = restored['applied']
                meta['step_interface'] = restored['interface']
            if args.continuous_change:
                if len(events) != cfg['bursts']:
                    raise RuntimeError('Incomplete burst stream in continuous mode')
                meta['delay_change'] = read(changer, 'changed')['marker']
                meta['change_clock'] = meta.pop('change_source_ns')
            if not static:
                send(changer, 'restore')
                read(changer, 'restored')
                if changer.wait(timeout=15):
                    raise RuntimeError('Router worker failed to finish')
                meta['restoration_verified'] = True
            if src.wait(timeout=15):
                raise RuntimeError('Source worker failed to finish')
            if not static:
                for i, client in enumerate(clients):
                    send(client, 'finish')
                    capture = read(client, 'capture')
                    (out/f'client{i}.csv').write_text(capture['csv'])
                    save(out/f'client{i}.capture.json', capture['metadata'])
                    if client.wait(timeout=15):
                        raise RuntimeError(f'Receiver {i} cleanup failed')
        if static:
            from pico_scale_metrics import score_static
            metrics = score_static(out, events, roles, arrival_interval, last_arrivals=bool(steps))
            if steps:
                from pico_step_metrics import score_steps
                markers = result['change']['steps']
                if len(markers) != steps:
                    raise RuntimeError('Missing scheduled path changes')
                score_steps(out, markers, events, arm)
            save(out/'metrics.json', metrics)
            access_scored = None
            if access:
                from pico_access_metrics import score_access
                access_scored = score_access(out, roles, events, arrival_interval, args.completion_budget_ms)
                if cfg['observe_all']:
                    score_access(out, roles, events, arrival_interval, args.completion_budget_ms,
                                 first_access=('*', 'socket'), output=out/'socket-access.csv')
                if cfg.get('observe_sink'):
                    score_access(out, roles, events, arrival_interval, args.completion_budget_ms,
                                 first_access=(cfg['observe_sink'], 'socket'), output=out/'sink-1-access.csv')
                meta['bounded_application_updates'] = access_scored
                if steps and getattr(args, 'compare_adaptive_probes', False):
                    from pico_access_metrics import score_post_change
                    score_post_change(out)
            complete = (metrics['offered'] == static_updates and metrics['sent'] == metrics['delivered']
                        and (steps or getattr(args, 'compare_probe_cadences', False) or metrics['sent'] == static_updates)
                        and metrics['gap_upper_ms']['samples'] > 0
                        and (access_scored is None or access_scored > 0)
                        and (not adaptive_release or result['change']['ddp_samples_final'] > 1000)
                        and (cfg['rtt_divisor'] or metrics['ready_expected_reference'] > 0)
                        and (arm != 'disco' or meta['trace_verified']))
            if 'suite_control' in cfg:
                # Packet loss and an unresolved reference are measured outcomes.
                complete = (metrics['offered'] == static_updates and meta['trace_verified'])
                if cfg['suite_control'].get('cpu_trace_off'):
                    complete = (metrics['offered'] == static_updates and result['cpu_trace_off']
                                and not result['verified'] and not (out/'dequeue.log').exists()
                                and metrics['sent'] > 0 and access_scored and access_scored > 0)
                    meta['cpu_trace_off'] = True
            meta.update(status='complete' if complete else 'partial', bursts=len(events))
            print(f"{arm}: {metrics['delivered']}/{metrics['sent']} delivered to all {len(roles)}; "
                  f"{metrics['skipped_no_plan']}/{metrics['offered']} offered batches skipped; "
                  f"upper gap (ms) {metrics['gap_upper_ms']}", flush=True)
            return complete
        if args.continuous_change:
            meta['change_source_ns'] = map_router_change(meta['delay_change'], meta['change_clock'])
        summary = score(out, events, meta['change_source_ns'], continuous=args.continuous_change)
        summary['settled_holds'] = settled_holds(events, meta['change_source_ns'])
        if phase:
            meta['observed_phase'] = phase_placement(events, meta['change_source_ns'], target_burst)
            print(f"  Requested {phase}, measured {meta['observed_phase']}; "
                  f"settled holds {summary['settled_holds']['latency_ms']} ms", flush=True)
            print(f"  Updates using old reference: {summary['old_reference_after_step']} definitely "
                  f"after the step; {summary['old_reference_inside_step_bracket']} inside its bracket", flush=True)
        if args.continuous_change:
            timing = change_timing(events, meta['change_source_ns'], summary['first_new_reference_burst'])
            summary['change_timing'] = timing
            print(f"  Router step bracket {timing['change_window_ms']:.2f} ms, "
                  f"sink-1 probe sends inside {timing['sink1_probe_tx_in_window']}, "
                  f"largest crossing probe gap (ms) {timing['max_sink1_tx_gap_across_window_ms']}", flush=True)
            print('  Withdrawal latency bounds (ms):', timing['withdrawals'],
                  '| new reference latency bounds (ms):', timing['new_reference_latency_ms'], flush=True)
        save(out/'metrics.json', summary)
        phases = summary['by_send_phase']
        complete = (len(events) == cfg['bursts'] and summary['before_and_after_used']
                    and all(p['sent'] == p['complete'] for p in phases.values())
                    and all(phases.get(p, {}).get('skew_upper_ms', {}).get('samples') for p in ('before','after'))
                    and (not phase or (meta['observed_phase'] == phase and summary['settled_holds']['recovered']))
                    and (not args.continuous_change or timing['max_sink1_tx_gap_across_window_ms'] is not None)
                    and (arm == 'fq' or meta['trace_verified']))
        meta['status'] = 'complete' if complete else 'partial'
        print(f"{arm} {meta['status']} | first new reference in burst {summary['first_new_reference_burst']}",
              flush=True)
        for phase, data in phases.items():
            hi = data['skew_upper_ms']
            print(f"  {phase}: {data['complete']}/{data['sent']} delivered, "
                  f"{hi['samples']} bounded, upper skew p50/p99 (ms) = {hi['p50']} / {hi['p99']}",
                  flush=True)
        if args.early_withdrawal:
            transition = phases.get('transition', {}).get('by_pico_status', {})
            decisions = {status: group['sent'] for status, group in transition.items()}
            print("  Transition decisions:", decisions, flush=True)
        if args.early_withdrawal and not args.continuous_change:
            for event in events:
                when = event.get('withdrawal', {}).get('withdrawn_source_ns')
                if when is not None:
                    ack = meta['change_source_ns']['after_ns']
                    print(f"  Withdrawal in burst {event['burst'] + 1}: {(when-ack)/1e6:.1f} ms "
                          f"relative to change acknowledgement, "
                          f"{(event['published_source_ns']-when)/1e6:.1f} ms before publication", flush=True)
        return complete
    except BaseException as exc:
        meta.update(status='failed', error=str(exc))
        raise
    finally:
        save(out/'run.json', meta)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory', type=Path, default=STANDALONE/'emulab.json')
    parser.add_argument('--user')
    parser.add_argument('--source', default='10.237.0.1', type=str)
    parser.add_argument('--gateway', default='10.237.0.2', type=str)
    parser.add_argument('--arm', choices=['both','fq','disco'], default='both')
    parser.add_argument('--short-bursts', action='store_true',
                        help='publish after 25 probe rounds for 40 bursts (1,000 rounds per sink)')
    parser.add_argument('--early-withdrawal', action='store_true',
                        help='withdraw holds within a burst on two consecutive reference-order reversals')
    parser.add_argument('--continuous-change', action='store_true',
                        help='keep probes running while the controller changes the router delay independently')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--phase-sweep', action='store_true',
                        help='run start/middle/end inversions with short bursts and early withdrawal')
    parser.add_argument('--repeats', type=int, default=1, help='replicates per phase with --phase-sweep')
    args = parser.parse_args()
    if args.repeats < 1 or (args.repeats != 1 and not args.phase_sweep):
        parser.error('--repeats must be positive and requires --phase-sweep for multiple repeats')
    if args.phase_sweep:
        args.short_bursts = args.early_withdrawal = args.continuous_change = True
    if sys.platform != 'linux':
        parser.error('Run from the Ubuntu controller with SSH access to the allocation')
    inv = load_inventory(args.inventory)
    if set(inv['paths']) != set(ROLES) or 'source' not in inv['nodes']:
        parser.error('The inventory must specify source, router-2 and three named sinks')
    for value in [args.source, args.gateway]:
        ipaddress.IPv4Address(value)
    out = args.output or ROOT/'pico-xdp-emulab'/'pico-beacon-stub'/'results'/(
        time.strftime('pico-disco-%Y%m%d-%H%M%S-') + secrets.token_hex(3))
    out.mkdir(parents=True, exist_ok=False)
    print('Results:', out, flush=True)
    complete = True
    arms = ['fq','disco'] if args.arm == 'both' else [args.arm]
    for rep in range(args.repeats):
        phases = list(PHASE_TRIGGER) if args.phase_sweep else [None]
        shift = rep % len(phases)
        for i, phase in enumerate(phases[shift:] + phases[:shift]):
            trial = out
            if phase:
                trial = out / f'rep-{rep+1:02d}-{phase}'
                trial.mkdir()
            for arm in (arms[::-1] if (rep+i) % 2 else arms):
                if phase:
                    print(f'Replicate {rep+1}, {phase}, {arm}', flush=True)
                complete = run_arm(args, inv, trial/arm, arm, phase) and complete
    return 0 if complete else 2


if __name__ == '__main__':
    raise SystemExit(main())
