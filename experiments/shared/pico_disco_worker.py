"""Emulab workers for the live PICO + DISCO experiment (Linux)."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext, contextmanager
from pathlib import Path
from types import SimpleNamespace
import json
import errno
import os
import select
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

from pico_report_transfer import send_file


def emit(kind, **data):
    print(json.dumps(dict(kind=kind, **data), allow_nan=False), flush=True)


def command(*args):
    return subprocess.check_output(args, text=True, timeout=45).strip()


@contextmanager
def suite_measurement(cfg, args, evidence):
    if 'suite_control' not in cfg:
        yield
        return
    import resource
    from pico_path_steps import run_schedule
    control = cfg['suite_control']
    def cpu():
        return sum(u.ru_utime + u.ru_stime for u in
                   (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))
    stop = threading.Event()
    before = cpu()
    thread_before = time.thread_time()
    start = time.monotonic_ns()
    window = []
    if control.get('cpu_pair'):
        def mark_window():
            window.append((time.monotonic_ns(),cpu(),time.thread_time()))
        args.mark_offer_window = mark_window
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = None
        if control['step_count']:
            def begin():
                nonlocal task
                task = pool.submit(run_schedule, control, stop)
            args.before_updates = begin
        try:
            yield
        finally:
            stop.set()
        if task:
            evidence['suite_steps'] = task.result()
    evidence.update(sender_cpu_seconds=cpu()-before,sender_elapsed_seconds=(time.monotonic_ns()-start)/1e9,
                    send_thread_cpu_seconds=time.thread_time()-thread_before)
    if window:
        if len(window)!=2:
            raise ValueError('Incomplete CPU observation window')
        first,last = window
        evidence.update(offer_elapsed_seconds=(last[0]-first[0])/1e9,
                        offer_process_seconds=last[1]-first[1],offer_send_thread_seconds=last[2]-first[2])


def suite_warmup_ready(cfg):
    if cfg.get('suite_control',{}).get('tcp_at_warmup'):
        emit('warmup_ready')
        acknowledgement('traffic_loaded',120)


def acknowledgement(expected, timeout, clock_socket=None, cfg=None, probe_socket=None):
    readers = [sys.stdin]
    if clock_socket is not None:
        from router import BEACON, CLOCK
        token = bytes.fromhex(cfg['session'])
        readers.append(clock_socket)
    if probe_socket is not None:
        source = socket.inet_aton(cfg['source'])
        sink = socket.inet_aton(cfg['branches']['sink-1']['sink_ip'])
        beacon = BEACON.pack(token, cfg['trigger_seq'], 0)
        readers.append(probe_socket)
    deadline = time.monotonic() + timeout
    while True:
        ready = select.select(readers, [], [], max(0, deadline - time.monotonic()))[0]
        if not ready or time.monotonic() >= deadline:
            raise TimeoutError(f'Controller timed out waiting for {expected}')
        if sys.stdin in ready:
            if sys.stdin.readline().strip() != expected or probe_socket is not None:
                raise RuntimeError(f'Controller disconnected before {expected}')
            return
        if probe_socket is not None and probe_socket in ready:
            packet = probe_socket.recv(256)
            if is_trigger_probe(packet, source, sink, beacon):
                return
        if clock_socket not in ready:
            continue
        data, peer = clock_socket.recvfrom(128)
        rx = time.monotonic_ns()
        if peer[0] == cfg['source'] and len(data) == BEACON.size:
            key, seq, sent = BEACON.unpack(data)
            if key == token:
                clock_socket.sendto(CLOCK.pack(key, seq, sent, rx, time.monotonic_ns()), peer)


def is_trigger_probe(packet, source, sink, beacon):
    from router import PORT
    if (len(packet) < 28 or packet[0] >> 4 != 4 or packet[9] != 17
            or packet[12:16] != source or packet[16:20] != sink):
        return False
    udp = (packet[0] & 15) * 4
    if udp < 20 or len(packet) < udp + 8 or int.from_bytes(packet[6:8], 'big') & 0x3fff:
        return False
    port, size = struct.unpack_from('!HH', packet, udp + 2)
    return port == PORT and size == 8 + len(beacon) and packet[udp+8:udp+size] == beacon


def experiment_routes(stack, local_ip, gateway, destinations):
    rows = json.loads(command('ip', '-j', '-4', 'addr', 'show', 'to', local_ip + '/32'))
    if len(rows) != 1:
        raise ValueError(f'Missing experiment address {local_ip}')
    dev = rows[0]['ifname']
    mgmt = os.environ.get('SSH_CONNECTION', '').split()
    if mgmt and json.loads(command('ip', '-j', 'route', 'get', mgmt[0]))[0]['dev'] == dev:
        raise ValueError(f'{dev} carries SSH management traffic')
    for dst in destinations:
        route = json.loads(command('ip', '-j', '-4', 'route', 'get', dst, 'from', local_ip))[0]
        if route.get('dev') == dev and route.get('gateway') == gateway:
            continue
        args = (dst + '/32', 'via', gateway, 'dev', dev, 'src', local_ip)
        command('ip', 'route', 'add', *args)
        stack.callback(command, 'ip', 'route', 'del', *args)
    return dev


def receiver(cfg):
    if cfg.get('rtt_divisor'):
        raise ValueError('Retired XDP RTT control. Submit the application-ping SAGLU campaign.')
    from disco_udp import PORT
    from run_local import stop_client, wait_for_clients
    role = cfg['role']
    path = cfg['branches'][role]
    with ExitStack() as stack:
        experiment_routes(stack, path['sink_ip'], path['router_ip'], [cfg['source']])
        proc = subprocess.Popen([sys.executable, '-u', 'disco_udp.py', 'client',
                                 '--bind', path['sink_ip'], '--receiver', str(cfg['roles'].index(role)),
                                 '--data-port', str(cfg.get('data_port', PORT)),
                                 '--output', 'rx.csv', '--clock-map',
                                 *(['--observe-access'] if cfg.get('observe_sink') == role or cfg.get('observe_all') else []),
                                 *(['--access-capture'] if cfg.get('access_capture') or cfg.get('access_headroom_ms') else [])], stdout=sys.stderr)
        stack.callback(stop_client, proc)
        try:
            wait_for_clients([proc], [Path('rx.capture.json')])
        except RuntimeError:
            if proc.poll() == errno.EADDRINUSE:
                emit('port_busy', role=role, port=cfg.get('data_port', PORT))
                return
            raise
        emit('listening')
        acknowledgement('finish', 1800 if 'static_updates' in cfg else 550)
        if stop_client(proc):
            raise RuntimeError(f'{role} capture failed')
        meta = json.loads(Path('rx.capture.json').read_text())
        if meta['status'] != 'closed' or meta['timestamp_source'] != 'kernel_rx':
            raise RuntimeError(f'{role} capture did not close with kernel timestamps')
        if 'static_updates' in cfg:
            emit('capture', metadata=meta)
            send_file(Path('rx.csv'), sys.stdout)
        else:
            emit('capture', csv=Path('rx.csv').read_text(), metadata=meta)


def changer(cfg):
    from inversion import invert
    if Path('/proc/sys/net/ipv4/ip_forward').read_text().strip() != '1':
        raise RuntimeError('router-2 must forward IPv4 on the experiment paths')
    with ExitStack() as stack:
        clock_socket = None
        if cfg.get('continuous_change'):
            clock_socket = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            clock_socket.bind((cfg['gateway'], 0))
        probe_socket = None
        if cfg.get('trigger_seq') is not None:
            ingress, = json.loads(command('ip', '-j', '-4', 'addr', 'show', 'to', cfg['gateway'] + '/32'))
            # SOCK_DGRAM presents the IP header on both VLAN and untagged devices.
            probe_socket = stack.enter_context(socket.socket(socket.AF_PACKET, socket.SOCK_DGRAM,
                                                            socket.htons(0x0800)))
            probe_socket.bind((ingress['ifname'], 0x0800))
        def wait_for_trigger():
            emit('ready', clock_peer=clock_socket.getsockname() if clock_socket else None)
            acknowledgement('invert', 450, clock_socket, cfg, probe_socket)
        if probe_socket is None:
            wait_for_trigger()
        path = cfg['branches']['sink-1']
        with invert({'sink-1': dict(router=path['router_ip'], sink=path['sink_ip'])},
                    wait_for_trigger=wait_for_trigger if probe_socket is not None else None) as marker:
            emit('changed', marker=marker)
            acknowledgement('restore', 300, clock_socket, cfg)
    emit('restored')


def source(cfg):
    import disco_udp
    from run_sender import collect_dequeues
    from service import events
    roles = cfg['roles']
    clients = [cfg['branches'][r]['sink_ip'] for r in roles]
    active = cfg['arm'] == 'disco'
    cpu_trace_off = cfg.get('suite_control',{}).get('cpu_trace_off',False)
    tracing = active and not cpu_trace_off
    static = 'static_updates' in cfg
    kind = 'fq' if static and not active else 'disco'
    data_port = cfg.get('data_port', disco_udp.PORT)
    if kind == 'disco':
        if Path('/sys/module/sch_disco').exists():
            raise RuntimeError('The source already has sch_disco loaded')
        subprocess.run(['make'], check=True, stdout=sys.stderr, timeout=120)
    with ExitStack() as stack:
        dev = experiment_routes(stack, cfg['source'], cfg['gateway'], clients)
        initial = command('tc', 'qdisc', 'show', 'dev', dev)
        roots = [line.split() for line in initial.splitlines() if ' root ' in line + ' ']
        if len(roots) != 1 or roots[0][2] != '0:':
            raise RuntimeError(f'{dev} has an existing configured root qdisc: {initial}')
        if kind == 'disco':
            command('insmod', './sch_disco.ko', f'disco_port={data_port if active else 0}',
                    f'disco_probe_receivers={len(roles) if active else 0}',
                    f'disco_batch_beacons={int(bool(cfg.get("batch_beacons",active)))}',
                    f'disco_compact_probes={int(cfg.get("burst_request_bytes")==20)}',
                    f'disco_scheduled_probes={int(bool(cfg.get("scheduled_probes")))}',
                    f'disco_require_plan={int(static and active)}',
                    'disco_bucket_us=1000', f'disco_trace={int(tracing)}')
            stack.callback(command, 'rmmod', 'sch_disco')
        command('tc', 'qdisc', 'add', 'dev', dev, 'root', 'handle', 'd15c:', kind)
        stack.callback(command, 'tc', 'qdisc', 'del', 'dev', dev, 'root', 'handle', 'd15c:')
        if cpu_trace_off and Path('/sys/module/sch_disco/parameters/disco_trace').read_text().strip() not in ('N','0'):
            raise RuntimeError('Per-packet tracing is still enabled')
        trace = stack.enter_context(collect_dequeues(dev) if tracing else nullcontext([]))
        args = SimpleNamespace(clients=clients, source=cfg['source'], mode='fq' if cfg['arm']=='hold-release' else cfg['arm'], interface=dev,
                               sendmmsg=cfg.get('sendmmsg',False),
                               access_headroom_ms=cfg.get('access_headroom_ms', 0), data_port=data_port,
                               access_capture=cfg.get('access_capture', False),
                               adaptive_probes=cfg.get('adaptive_probes', False),
                               weighted_recovery=cfg.get('weighted_recovery', False) or cfg.get('adaptive_probes', False),
                               plan_policy=cfg.get('plan_policy'),
                               qdisc_parent=None, qdisc_kind=kind, require_batch_plan=static and active,
                               updates=cfg.get('static_updates', 1000),
                               packets=1, interval_ms=cfg.get('application_interval_ms', 40),
                               feedback_wait_ms=1000, bucket_us=1000, output='receipts.csv',
                               manifest='manifest.csv')
        targets = None
        if cpu_trace_off:
            args.defer_manifest = True
        if cfg.get('scheduled_probes'):
            from pico_scheduled_probes import ProbeCalendar, TargetTables
            targets = TargetTables()
            calendar = ProbeCalendar(args.interval_ms*1_000_000, 1_000_000_000//cfg['hz'],
                                     cfg.get('report_timeout_ms',150)*1_000_000)
            cfg['_probe_calendar'] = calendar
            args.reserve_probe_ticks = calendar.reserve
            if cfg.get('paired_recovery'):
                args.observe_probe_offer = calendar.observe_offer
        elif cfg.get('batch_beacons',active):
            from functools import partial
            from pico_batch_beacons import batch_beacons
            args.batch_beacons = partial(batch_beacons, cfg['paths'], bytes.fromhex(cfg['session']))
        latest = None
        args.app_jitter_seed = cfg.pop('app_jitter_seed', None)
        calibration = {}
        lock = threading.Condition()
        weighted = None
        guard = None
        published = (None, None, {})
        if args.weighted_recovery or args.plan_policy == 'disco-predictor':
            from pico_change_predictor import WeightedPlans, oldest_probe_ns
            weighted = WeightedPlans(roles, cfg['session'])
            if cfg.get('continuous_probing') and cfg.get('early_withdrawal'):
                from pico_change_predictor import WithdrawalRecovery
                from router import forward_bounds
                guard = WithdrawalRecovery(roles,cfg['max_age_ms']*1_000_000)
        elif args.plan_policy:
            from pico_change_predictor import oldest_probe_ns
        stop = threading.Event()
        step_task = None
        warming = bool(cfg.get('warmup_updates'))
        if cfg.get('adaptive_release'):
            args.adaptive_release = disco_udp.AdaptiveRelease(len(clients), args.access_headroom_ms)

        def withdraw(trigger):
            nonlocal latest, published
            with lock:
                now = time.monotonic_ns()
                if latest and latest['version'] == trigger['version'] and now <= latest['expires_router_ns']:
                    latest = dict(latest, withdrawn=True)
                    if guard is not None:
                        guard.withdraw(trigger)
                    if weighted is not None:
                        weighted.snapshot = None
                    published = (latest,None,published[2])
                    if targets is not None:
                        targets.publish((0, 0), latest, now)
                    trigger['withdrawn_source_ns'] = now
                    lock.notify_all()

        if cfg.get('step_count'):
            def start_steps():
                nonlocal step_task
                if warming:
                    return
                from pico_path_steps import run_schedule
                step_task = pool.submit(run_schedule, cfg, stop)
            args.before_updates = start_steps

        ping_plan = None
        def plan_group(created=None, recovering=False, target=None):
            if cfg.get('rtt_divisor'):
                now = time.monotonic_ns()
                with lock:
                    current = ping_plan
                usable = current is not None and now < current[2]
                ref, holds = current[:2] if usable else (0, [0]*len(roles))
                return ref, holds, dict(decision_ns=now, pico_session=cfg['session'],
                                        pico_version=current[3] if usable else '', pico_status='ready' if usable else 'expired',
                                        valid_until_ns=current[2] if usable else '', access_offsets=[None]*len(roles))
            if args.adaptive_probes:
                cfg['app_epoch_ns'] = created
            if weighted is not None:
                period = args.interval_ms * 1_000_000
                proof = {}
                with lock:
                    vector, forecast, clocks = published
                    now = time.monotonic_ns()
                    if target is not None:
                        vector = targets.choose(target, vector, now)
                    if guard is not None and guard.trigger:
                        choice = guard.choose(now, period, recovering)
                        proof['withdrawn_version'] = guard.trigger['version']
                        if choice[3]=='provisional':
                            proof['provisional_first_seq'],proof['provisional_last_seq'] = guard.trigger['sequences']
                            provisional_oldest = guard.plan[2]
                    else:
                        choice = weighted.choose(forecast, vector, now, period, args.weighted_recovery, recovering)
                ref, holds, status, origin, expiry, version = choice
                decision = dict(pico_session=cfg['session'], pico_version=version, pico_status=status,
                                plan_origin=origin, reference_changes=forecast.changes if forecast else 0, **proof)
                evidence = oldest_probe_ns(vector) if origin == 'measured' else (
                    forecast.oldest_probe if forecast and origin in ('weighted', 'zero-expired') else None)
                decision['evidence_age_ns'] = now-evidence if evidence is not None else ''
                if origin=='provisional':
                    decision['evidence_age_ns'] = now-provisional_oldest
                if args.require_batch_plan:
                    decision['valid_until_ns'] = expiry
                if args.access_capture or args.access_headroom_ms:
                    decision['access_offsets'] = [
                        (sample['low'] + sample['high'])//2
                        if sample and 0 <= now-sample['t4'] <= cfg['max_age_ms']*1_000_000 else None
                        for sample in (clocks.get(r) for r in roles)]
                end = time.monotonic_ns()
                decision.update(decision_ns=end, plan_elapsed_ns=end-created)
                return ref, holds, decision
            with lock:
                gate = {}
                while True:
                    now = time.monotonic_ns()
                    vector = targets.choose(target, latest, now) if target is not None else latest
                    ref, holds, status = disco_udp.pico_plan(vector, roles, now, 1000, cfg['session'], args.mode)
                    if not args.plan_policy:
                        break
                    probe = oldest_probe_ns(vector) if vector else None
                    if status == 'ready':
                        if now - probe > cfg['probe_freshness_ms'] * 1_000_000:
                            status = 'stale-probe'
                    if not gate:
                        gate = dict(gate_initial_reason=status)
                    remaining = created + cfg['barrier_wait_ms'] * 1_000_000 - now
                    if status == 'ready' or remaining <= 0:
                        if status == 'ready' and gate['gate_initial_reason'] != 'ready' and remaining < 0:
                            status = 'barrier-timeout'
                        gate.update(gate_wait_ns=now-created, oldest_probe_ns=probe)
                        break
                    lock.wait(remaining / 1e9)
                if args.access_headroom_ms:
                    offsets = []
                    for role in roles:
                        sample = calibration.get(role)
                        fresh = sample and 0 <= now-sample['t4'] <= cfg['max_age_ms']*1_000_000
                        offsets.append((sample['low']+sample['high'])//2 if fresh else None)
            decision = dict(decision_ns=now, pico_session=cfg['session'],
                                    pico_version=vector['version'] if vector else '', pico_status=status, **gate)
            if args.access_capture or args.access_headroom_ms:
                decision['access_offsets'] = offsets if args.access_headroom_ms else [None] * len(roles)
            if args.require_batch_plan:
                decision['valid_until_ns'] = vector['expires_router_ns'] if vector else ''
            return ref, holds, decision

        change = {}
        continuous = cfg.get('continuous_change', False)
        if continuous:
            from router import calibrate
            clock_args = bytes.fromhex(cfg['session']), cfg['clock_peer']
            change['clock_before'], _ = calibrate(*clock_args)
        stream_watch = None
        withdrawal_log = None
        withdrawal_seq = -1
        def stream_reply(role, seq, sent, rx, seen, clock):
            nonlocal withdrawal_log, withdrawal_seq
            with lock:
                if guard is not None:
                    guard.reply(role,seq,sent,forward_bounds(sent,rx,seen,clock,clock))
                if not stream_watch or stream_watch.trigger:
                    return
                stream_watch.reply(role, seq, sent, rx, seen, clock)
                trigger = stream_watch.trigger
                if trigger and 'withdrawn_source_ns' in trigger:
                    withdrawal_log = trigger
                    withdrawal_seq = max(trigger['sequences'])
                # Only adjacent rounds can trigger withdrawal.
                if seq % 16 == 0:
                    for history in (stream_watch.bounds, *stream_watch.crossings.values()):
                        for old in list(history):
                            if old < seq-16:
                                del history[old]

        options = {'on_continuous_reply': stream_reply} if cfg.get('continuous_probing') else {}
        reports = events(cfg, withdraw=withdraw if cfg['early_withdrawal'] else None, **options)
        stack.callback(reports.close)
        # The worker runs in a private source-local temporary directory. A full
        # 16-sink report can block on the controller SSH pipe for several seconds.
        archive = stack.enter_context(Path('bursts.jsonl').open('x', encoding='utf-8')) if static else None
        archived_bursts = 0
        pending_archive = []

        def record(event):
            nonlocal archived_bursts
            if archive is None:
                emit('burst', event=event)
            else:
                if cpu_trace_off:
                    pending_archive.append(event)
                else:
                    archive.write(json.dumps(event, allow_nan=False) + '\n')
                archived_bursts += 1

        if cfg.get('cross_mbps'):
            emit('cross_start')
            acknowledgement('cross_ready', 120)
        def update_plan(event):
            nonlocal latest, stream_watch, withdrawal_log, published, ping_plan
            with lock:
                if cfg.get('rtt_divisor'):
                    from statistics import median
                    samples = [s for s in event['samples'] if 'reply_router_ns' in s]
                    by_role = [[s['reply_router_ns']-s['tx_router_ns'] for s in samples if s['sink']==r] for r in roles]
                    if all(by_role):
                        times = [median(v) for v in by_role]
                        eligible = [i for i,t in enumerate(times) if t < 200_000_000]
                        if eligible:
                            ref = max(eligible,key=times.__getitem__)
                            unit = 1_000_000 * cfg['rtt_divisor']
                            holds = [int((max(0,times[ref]-t)+unit/2)//unit)*1000 for t in times]
                            expiry = min(s['tx_router_ns'] for s in samples)+1_000_000_000
                            ping_plan = ref, holds, expiry, event['burst']+1
                latest = event['forecast']
                if cfg.get('continuous_probing') and cfg['early_withdrawal']:
                    from service import ReferenceWatch
                    if withdrawal_log:
                        event['withdrawal'] = withdrawal_log
                        withdrawal_log = None
                    if latest and latest['source_seq'] < withdrawal_seq:
                        latest = event['forecast'] = None
                    if guard is not None:
                        guard.confirm(latest)
                        if guard.trigger:
                            latest = event['forecast'] = None
                    if latest and latest['reference']:
                        if stream_watch and not stream_watch.trigger and stream_watch.prior['reference'] == latest['reference']:
                            # In-flight beacons sent under this same reference remain eligible.
                            stream_watch.prior = dict(latest, decision_router_ns=stream_watch.prior['decision_router_ns'])
                        else:
                            stream_watch = ReferenceWatch(latest, withdraw)
                    else:
                        stream_watch = None
                if args.access_headroom_ms:
                    calibration.update({r:s for r,s in event['clock_after'].items() if s})
                if weighted is not None:
                    weighted.observe(latest, time.monotonic_ns())
                    published = (latest, weighted.snapshot, calibration.copy())
                if targets is not None:
                    targets.publish((event['target_coflow'], event['target_message']), latest, time.monotonic_ns())
                event['published_source_ns'] = time.monotonic_ns()
                lock.notify_all()

        if static:
            first = next(reports)
            if cfg.get('scheduled_probes') and not any('reply_router_ns' in s for s in first['samples']):
                raise RuntimeError('No scheduled-tag XDP replies during bootstrap')
            update_plan(first)
            record(first)
        def send_traffic():
            nonlocal warming
            if warming:
                suite_warmup_ready(cfg)
                warm_args = SimpleNamespace(**vars(args))
                warm_args.updates = cfg['warmup_updates']
                if args.app_jitter_seed is not None:
                    warm_args.app_jitter_seed = args.app_jitter_seed + 1000000
                warm_args.output, warm_args.manifest = 'warmup-receipts.csv','warmup-manifest.csv'
                disco_udp.server(warm_args, live_plan=plan_group, stopped=stop)
                if cfg.get('adaptive_release'):
                    change['ddp_samples_after_warmup'] = args.adaptive_release.observations
                warming = False
            with suite_measurement(cfg,args,change):
                disco_udp.server(args, live_plan=plan_group, stopped=stop)
            if cfg.get('adaptive_release'):
                change.update(ddp_samples_final=args.adaptive_release.observations,
                              ddp_final_headroom_us=args.adaptive_release.headroom_ns/1000)
        with ThreadPoolExecutor(max_workers=2 if cfg.get('step_count') else 1) as pool:
            sender = pool.submit(send_traffic)
            try:
                for event in reports:
                    if sender.done() and not static:
                        sender.result()
                        raise RuntimeError('Sender reached the update limit before PICO completed')
                    update_plan(event)
                    record(event)
                    if static and sender.done():
                        break
                    if not static and not continuous and event['burst'] + 1 == cfg['bursts'] // 2:
                        if (not latest or latest['reference'] != 'sink-3'
                                or time.monotonic_ns() > latest['expires_router_ns']):
                            raise RuntimeError('Expected sink-3 before inversion')
                        change['before_ns'] = time.monotonic_ns()
                        emit('invert')
                        acknowledgement('changed', 45)
                        change['after_ns'] = time.monotonic_ns()
                if static and not sender.done():
                    raise RuntimeError('Probe budget ended before the final update and feedback drain')
                time.sleep(.12)
            finally:
                stop.set()
                reports.close()
            sender.result()
            if cfg.get('step_count'):
                if step_task is None:
                    raise RuntimeError('Sender never started the change schedule')
                change['steps'] = step_task.result()
        if continuous:
            change['clock_after'], _ = calibrate(*clock_args)
        stats = command('tc', '-s', 'qdisc', 'show', 'dev', dev)
        for event in pending_archive:
            archive.write(json.dumps(event, allow_nan=False) + '\n')
    # The trace reader and the qdisc cleanup have both finished here.
    if static:
        emit('traffic_done', bursts=archived_bursts)
    files = ['manifest.csv', 'receipts.csv']
    if cfg.get('batch_beacons',active):
        files.append('manifest-beacon-replies.csv')
    if cfg.get('warmup_updates'):
        files.extend(['warmup-manifest.csv','warmup-receipts.csv'])
        if cfg.get('batch_beacons',active):
            files.append('warmup-manifest-beacon-replies.csv')
    verified = False
    if tracing:
        Path('dequeue.log').write_bytes(b''.join(trace))
        files.append('dequeue.log')
        # Verify actual qdisc holds against every planned data packet.
        from contextlib import redirect_stdout
        try:
            with redirect_stdout(sys.stderr):
                disco_udp.merge(SimpleNamespace(receipts='receipts.csv', kernel_log='dequeue.log',
                                                interface=dev, output='verified.csv'))
            verified = True
        except ValueError as exc:
            print(exc, file=sys.stderr)
        if Path('verified.csv').exists():
            files.append('verified.csv')
    metadata = dict(change=change, qdisc=stats, interface=dev, verified=verified,cpu_trace_off=cpu_trace_off)
    if static:
        files.insert(0, 'observations.jsonl')
        emit('data', files=files, **metadata)
        for name in files:
            send_file(Path('bursts.jsonl' if name == 'observations.jsonl' else name), sys.stdout)
    else:
        emit('data', artifacts={name: Path(name).read_text() for name in files}, **metadata)


def main(cfg):
    def interrupted(signum, frame):
        raise InterruptedError(f'Worker received signal {signum}')
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupted)
    if cfg['worker'] in ('gst-source','gst-sink'):
        from gstreamer_rtp import serve
        serve(cfg)
    elif cfg['worker'] == 'suite-router':
        from saglu_paths import serve
        serve(cfg)
    elif cfg['worker'] == 'saglu-source':
        from saglu_sender import serve
        serve(cfg)
    elif cfg['worker'] in ('load-sink','replay-source'):
        from sender_contention import load_sink, replay_source
        (load_sink if cfg['worker']=='load-sink' else replay_source)(cfg)
    elif cfg['worker'] == 'cross':
        from pico_cross_traffic import serve
        serve(cfg)
    elif cfg['worker'] == 'steps':
        from pico_path_steps import serve
        serve(cfg)
    else:
        {'source': source, 'receiver': receiver, 'changer': changer}[cfg['worker']](cfg)
