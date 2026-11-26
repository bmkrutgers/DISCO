"""Trusted UDP receiver groups for the DISCO egress qdisc."""

import argparse
from collections import deque
from contextlib import closing, nullcontext
from functools import partial
import csv
import errno
import heapq
import ipaddress
import json
import random
from pathlib import Path
import secrets
import select
import socket
import struct
import subprocess
import sys
import time


DATA = struct.Struct('!IIQIHHBBBB')
ACCESS = struct.Struct('!4sQ')
MAX_RECEIVERS = 16
RECEIPT = struct.Struct('!IIQBHIQB')
TIMESPEC = struct.Struct('=qq')
DATA_MAGIC, RECEIPT_MAGIC = 0x44495332, 0x44524332
PORT, RX_TIMESTAMP_OPTION = 49002, 64
REPORT_FIELDS = ('coflow_id', 'message_id', 'receiver', 'packet_index', 'client_ip',
                 'reference_receiver', 'planned_hold_us', 'server_send_ns',
                 'client_rx_ns', 'timestamp_source', 'feedback_rtt_us', 'status')
MANIFEST_FIELDS = ('coflow_id', 'message_id', 'generated_ns', 'receiver',
                   'packet_count', 'reference_receiver', 'planned_hold_us')


def verify_egress(args):
    for client in args.clients:
        output = subprocess.check_output(
            ['ip', '-j', '-4', 'route', 'get', client, 'from', args.source], text=True)
        try:
            routes = json.loads(output)
        except json.JSONDecodeError as error:
            raise ValueError(f'Invalid ip route JSON for {client}: {error}') from error
        if not routes:
            raise ValueError(f'No route to {client} from {args.source}')
        route = routes[0]
        if route.get('dev') != args.interface or route.get('type') == 'local':
            raise ValueError(f'{client} does not egress through {args.interface}: {route}')

    # tc may print raw option text in JSON mode for custom qdiscs. The plain
    # header identifies the qdisc kind and attachment without its options.
    qdiscs = subprocess.check_output(
        ['tc', 'qdisc', 'show', 'dev', args.interface], text=True)
    fields = [line.split() for line in qdiscs.splitlines()]
    attachment = ['parent', args.qdisc_parent] if args.qdisc_parent else ['root']
    kind = getattr(args, 'qdisc_kind', 'disco')
    if not any(parts[:2] == ['qdisc', kind] and parts[3:3 + len(attachment)] == attachment
               for parts in fields):
        raise ValueError(f'attach the {kind} qdisc at {" ".join(attachment)} on {args.interface} first')
    if args.qdisc_parent and kind != 'etf':
        root = args.qdisc_parent.split(':', 1)[0] + ':'
        if not any(parts[:4] == ['qdisc', 'htb', root, 'root'] for parts in fields):
            raise ValueError(f'attach the shared HTB shaper on {args.interface} first')
    if (kind == 'fq' and args.mode == 'fq') or (kind == 'prio' and args.mode == 'saglu') or (kind == 'etf' and args.mode == 'etf'):
        return
    params = Path('/sys/module/sch_disco/parameters')
    required_port = getattr(args, 'data_port', PORT) if args.mode == 'disco' else 0
    if int((params / 'disco_port').read_text()) != required_port:
        raise ValueError(f'load sch_disco with disco_port={required_port} for {args.mode}')
    if int((params / 'disco_bucket_us').read_text()) != args.bucket_us:
        raise ValueError('the server bucket width must match disco_bucket_us')


def plan(path_us, bucket_us, mode):
    if not 1 <= bucket_us <= 500_000 or any(value < 0 for value in path_us):
        raise ValueError('use nonnegative path delays and a bucket width in 1..500000 us')
    rounded = [(value + bucket_us // 2) // bucket_us * bucket_us for value in path_us]
    reference = max(range(len(rounded)), key=rounded.__getitem__)
    holds = [rounded[reference] - delay for delay in rounded] if mode == 'disco' else [0] * len(rounded)
    if max(holds) > 500_000:
        raise ValueError('maximum hold exceeds the qdisc limit of 500000 us')
    return reference, holds


TWO_PROBE_RELEASE_MS = 12
INITIAL_RELEASE_MS = 20


def initial_release_ms(two_probe, completion_budget_ms):
    """Existing experiment presets, selected independently of the network conditions."""
    return TWO_PROBE_RELEASE_MS if two_probe or completion_budget_ms == 15 else INITIAL_RELEASE_MS


class AdaptiveRelease:
    """CloudEx outbound DDP: one observation per update across all gateways."""
    def __init__(self, receivers, initial_ms=INITIAL_RELEASE_MS):
        self.receivers = receivers
        self.headroom_ns = initial_ms * 1_000_000
        self.window = deque(maxlen=1000)
        self.late_count = 0
        self.observations = 0
        self.pending = {}

    def receipt(self, coflow, message, late):
        # Called once per validated receiver receipt. 2 means clock-uncertain.
        key = coflow, message
        flags = self.pending.setdefault(key, [])
        flags.append(late)
        if len(flags) < self.receivers:
            return
        del self.pending[key]
        missed = 1 in flags
        if not missed and 2 in flags:
            return
        if len(self.window) == self.window.maxlen:
            self.late_count -= self.window[0]
        self.window.append(missed)
        self.observations += 1
        self.late_count += missed
        if len(self.window) == self.window.maxlen:
            adjustment = 5000 if self.late_count > 10 else -5000
            self.headroom_ns = max(0, self.headroom_ns + adjustment)


def collect_receipts(sock, until_ns, coflow, packets, adaptive=None, data_port=PORT, on_ack=None):
    while (remaining := until_ns - time.monotonic_ns()) > 0:
        readable, _, _ = select.select([sock], [], [], remaining / 1e9)
        if not readable:
            break
        payload, peer = sock.recvfrom(RECEIPT.size + 1)
        ack_ns = time.monotonic_ns()
        if len(payload) != RECEIPT.size + int(adaptive is not None):
            continue
        if adaptive is not None and payload[-1] > 2:
            continue
        magic, ack_coflow, message, receiver, index, hold, rx_ns, source = RECEIPT.unpack_from(payload)
        packet = packets.get((message, receiver, index))
        if (magic != RECEIPT_MAGIC or ack_coflow != coflow or source not in (0, 1) or
                not rx_ns or packet is None or packet['status'] != 'missing' or
                peer != (packet['client_ip'], data_port) or hold != packet['planned_hold_us']):
            continue
        packet.update(client_rx_ns=rx_ns, timestamp_source='kernel_rx' if source else 'userspace_rx',
                      feedback_rtt_us=(ack_ns - packet['_send_mono_ns']) / 1000, status='received')
        if on_ack is not None:
            on_ack(receiver, packet['_send_mono_ns'], ack_ns, hold)
        if adaptive is not None:
            adaptive.receipt(coflow, message, payload[-1])


def pico_plan(vector, roles, now_ns, bucket_us, session, mode):
    """Use one source-local PICO decision for all copies of an update."""
    if not vector:
        return 0, [0] * len(roles), 'unavailable'
    if (vector['schema'] != 'pico.delay.v1' or vector['clock'] != 'CLOCK_MONOTONIC'
            or vector['session'] != session or set(vector['delay_ns']) != set(roles)):
        raise ValueError('PICO feed identity or clock does not match the sender')
    if not vector['decision_router_ns'] <= now_ns <= vector['expires_router_ns']:
        return 0, [0] * len(roles), 'expired'
    if vector.get('withdrawn'):
        return 0, [0] * len(roles), 'withdrawn'
    if vector['reference'] is None or vector['hold_ns'] is None:
        return 0, [0] * len(roles), 'unresolved'
    ref = roles.index(vector['reference'])
    values = vector['hold_ns']
    if (set(values) != set(roles) or values[roles[ref]] != 0 or
            any(type(v) is not int or v < 0 for v in values.values())):
        raise ValueError('Invalid PICO hold vector')
    step = bucket_us * 1000
    holds = [((values[r] + step // 2) // step) * bucket_us for r in roles]
    if max(holds) > 500_000:
        return ref, [0] * len(roles), 'over-limit'
    return ref, holds if mode == 'disco' else [0] * len(roles), 'ready'


def offer_offsets(updates, period_ns, jitter_seed):
    rng = random.Random(jitter_seed) if jitter_seed is not None else None
    for message in range(1, updates+1):
        offset = (message-1)*period_ns
        if rng and 1 < message < updates:
            offset += rng.randint(-period_ns*45//100, period_ns*45//100)
        yield message, offset


def server(args, *, live_plan=None, stopped=None):
    args.clients = [str(ipaddress.IPv4Address(ip)) for ip in args.clients]
    args.source = str(ipaddress.IPv4Address(args.source))
    receivers = len(args.clients)
    if not 2 <= receivers <= MAX_RECEIVERS or len(set(args.clients)) != receivers:
        raise ValueError('provide 2..16 distinct destination IPv4 addresses')
    if not 1 <= args.updates <= 5000 or not 1 <= args.packets <= 64 or args.interval_ms < 1:
        raise ValueError('use 1..5000 updates, 1..64 packets, and a positive interval')
    if args.feedback_wait_ms < 1:
        raise ValueError('feedback wait must be positive')
    if live_plan is None:
        if len(args.path_us) != receivers:
            raise ValueError('provide one path delay per receiver')
        reference, holds = plan(args.path_us, args.bucket_us, args.mode)
    verify_egress(args)
    coflow = secrets.randbelow(2**32 - 1) + 1
    packets = {}
    manifest_path = args.manifest or str(Path(args.output).with_suffix('.manifest.csv'))
    if Path(manifest_path).resolve() == Path(args.output).resolve():
        raise ValueError('manifest and receipt output paths must differ')
    strict = getattr(args, 'require_batch_plan', False)
    access = bool(getattr(args, 'access_capture', False) or getattr(args, 'access_headroom_ms', 0))
    gated = bool(getattr(args, 'plan_policy', None))
    adaptive_probes = getattr(args, 'adaptive_probes', False)
    recovery_enabled = adaptive_probes or getattr(args, 'weighted_recovery', False)
    weighted = recovery_enabled or getattr(args, 'plan_policy', None) == 'disco-predictor'
    adaptive = getattr(args, 'adaptive_release', None)
    data_port = getattr(args, 'data_port', PORT)
    batch_sender = None
    if getattr(args, 'sendmmsg', False):
        from disco_sendmmsg import BatchSender
        batch_sender = BatchSender(args.clients, data_port, args.packets)
    pair = getattr(args, 'batch_beacons', None)
    collect = partial(collect_receipts, adaptive=adaptive, data_port=data_port,
                      on_ack=getattr(args, 'on_ack', None))
    if strict:
        from disco_batch import BatchPlans
    with closing(BatchPlans(args.interface, args.source, getattr(args,'plan_parent',0xffffffff))) if strict else nullcontext() as plans, \
            pair(coflow, manifest_path) if pair else nullcontext() as probes, \
            open(manifest_path, 'x', newline='', encoding='utf-8', buffering=1) as manifest_file, \
            open(args.output, 'x', newline='', encoding='utf-8') as report, \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        extra = ('decision_ns', 'pico_session', 'pico_version', 'pico_status') if live_plan else ()
        if access:
            extra += ('created_mono_ns', 'release_source_ns')
        if getattr(args, 'app_jitter_seed', None) is not None:
            extra += ('app_due_offset_ns',)
        if pair:
            if not access:
                extra += ('created_mono_ns',)
            extra += ('beacon_seq','beacon_submission_complete','plan_start_ns')
        if adaptive is not None:
            extra += ('ddp_observations','ddp_window_late')
        if strict:
            extra += ('valid_until_ns', 'plan_ack_ns', 'first_send_ns')
        if weighted:
            extra += ('plan_origin', 'reference_changes', 'plan_elapsed_ns', 'evidence_age_ns',
                      'withdrawn_version','provisional_first_seq','provisional_last_seq')
        elif gated:
            extra += ('gate_initial_reason', 'gate_wait_ns', 'oldest_probe_ns',
                      'predicted_switch_ns', 'prediction_margin_ns')
        if batch_sender:
            extra += ('sendmmsg_calls',)
        manifest = csv.DictWriter(manifest_file, MANIFEST_FIELDS + extra)
        manifest.writeheader()
        deferred = [] if getattr(args,'defer_manifest',False) else None
        def write_batch(message, generated_ns, reference, holds, decision):
            for receiver, hold in enumerate(holds):
                manifest.writerow(dict(coflow_id=coflow, message_id=message, generated_ns=generated_ns,
                                       receiver=receiver, packet_count=args.packets,
                                       reference_receiver=reference, planned_hold_us=hold, **decision))
        def record_batch(message, generated_ns, reference, holds, decision):
            if deferred is None:
                write_batch(message, generated_ns, reference, holds, decision)
            else:
                deferred.append((message,generated_ns,reference,tuple(holds),decision.copy()))
        sock.bind((args.source, 0))
        timed = args.mode == 'etf'
        if timed:
            sock.setsockopt(socket.SOL_SOCKET, 61, struct.pack('=iI',time.CLOCK_TAI,0))
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1_048_576)
        banner = f'{args.mode} coflow={coflow} source={sock.getsockname()}'
        if live_plan is None:
            print(f'{banner} reference={reference} holds_us={holds}', flush=True)
        else:
            print(banner, file=sys.stderr, flush=True)
        before_updates = getattr(args, 'before_updates', None)
        reserve = getattr(args, 'reserve_probe_ticks', None)
        if reserve:
            start = reserve(coflow, args.updates)
            collect(sock, start, coflow, packets)
        if before_updates:
            before_updates()
        if not reserve:
            start = time.monotonic_ns()
        jitter_seed = getattr(args, 'app_jitter_seed', None)
        period = args.interval_ms * 1_000_000
        observe_offer = getattr(args, 'observe_probe_offer', None)
        recovering = False
        mark = getattr(args,'mark_offer_window',None)
        for message, offset in offer_offsets(args.updates, period, jitter_seed):
            due = start + offset
            collect(sock, due, coflow, packets)
            if stopped is not None and stopped.is_set():
                break
            if message==1 and mark:
                mark()
            decision = {}
            if pair or access or gated or recovery_enabled:
                created = time.monotonic_ns()
            if observe_offer:
                observe_offer(coflow, message, created)
            if pair:
                submitted = probes[0](message)
                plan_start = time.monotonic_ns()
            if live_plan is not None:
                if reserve:
                    reference, holds, decision = live_plan(created, recovering=recovering, target=(coflow, message))
                elif recovery_enabled:
                    reference, holds, decision = live_plan(created, recovering=recovering)
                else:
                    reference, holds, decision = live_plan(created) if gated else live_plan()
            if access:
                offsets = decision.pop('access_offsets')
                release = created + args.access_headroom_ms * 1_000_000 if args.mode == 'fq' else 0
                if adaptive is not None:
                    release = created + adaptive.headroom_ns
                    decision.update(ddp_observations=adaptive.observations, ddp_window_late=adaptive.late_count)
                decision.update(created_mono_ns=created, release_source_ns=release)
            if jitter_seed is not None:
                decision['app_due_offset_ns'] = due - start
            if pair:
                decision.update(created_mono_ns=created, beacon_seq=message,
                                beacon_submission_complete=int(submitted), plan_start_ns=plan_start)
                if not submitted:
                    decision['pico_status'] = 'beacon-incomplete'
            admitted = not pair or submitted
            if strict:
                admitted = decision['pico_status'] == 'ready'
                if admitted:
                    try:
                        admitted = plans.commit(coflow, message, args.packets, reference,
                                                holds, decision['valid_until_ns'])
                        if (not admitted and recovering and recovery_enabled and
                                decision['plan_origin'] in ('weighted','measured','provisional')):
                            # Evidence expired during installation. Keep the next offer deliverable.
                            now = time.monotonic_ns()
                            reference, holds = 0, [0] * receivers
                            decision.update(plan_origin='zero-install-expired', pico_version='',
                                            valid_until_ns=now+period, decision_ns=now, plan_elapsed_ns=now-created)
                            admitted = plans.commit(coflow, message, args.packets, reference,
                                                    holds, decision['valid_until_ns'])
                        if not admitted:
                            decision['pico_status'] = 'expired'
                    except OSError as exc:
                        if not pair or exc.errno != errno.ENODATA:
                            raise
                        admitted = False
                        decision['pico_status'] = 'beacon-incomplete'
                decision['plan_ack_ns'] = time.monotonic_ns() if admitted else ''
                decision['first_send_ns'] = ''
            generated_ns = time.time_ns()
            if timed:
                first_txtime = time.clock_gettime_ns(time.CLOCK_TAI) + args.txtime_lead_ns
            if not strict and not access:
                record_batch(message, generated_ns, reference, holds, decision)
            if batch_sender and admitted:
                tag = (b'DDP1' if adaptive is not None else b'ACC1') if access else None
                stamps, decision['sendmmsg_calls'] = batch_sender.send(
                    sock, coflow, message, reference, holds, tag, release if access else 0,
                    offsets if access else None)
            for receiver, ip in enumerate(args.clients):
                if not admitted:
                    break
                for index in range(args.packets):
                    wall, mono = (stamps[receiver*args.packets+index] if batch_sender else
                                  (time.time_ns(),time.monotonic_ns()))
                    packet = dict(coflow_id=coflow, message_id=message, receiver=receiver,
                                  packet_index=index, client_ip=ip, reference_receiver=reference,
                                  planned_hold_us=holds[receiver], server_send_ns=wall,
                                  _send_mono_ns=mono, status='missing')
                    if strict and receiver == 0 and index == 0:
                        decision['first_send_ns'] = packet['_send_mono_ns']
                    if not batch_sender:
                        header = DATA.pack(DATA_MAGIC, coflow, message, holds[receiver], index,
                                           args.packets, receiver, receivers, reference, 1)
                        body = bytes(64)
                        if access:
                            target = release + offsets[receiver] if release and offsets[receiver] is not None else 0
                            body = ACCESS.pack(b'DDP1' if adaptive is not None else b'ACC1', target).ljust(64, b'\0')
                        if timed:
                            stamp = struct.pack('=Q',first_txtime + holds[receiver]*1000)
                            sock.sendmsg([header+body],[(socket.SOL_SOCKET,61,stamp)],0,(ip,data_port))
                        else:
                            sock.sendto(header + body, (ip, data_port))
                    packets[message, receiver, index] = packet
            if strict or access:
                record_batch(message, generated_ns, reference, holds, decision)
            if recovery_enabled:
                recovering = not admitted or decision['plan_origin'] != 'measured'
            if pair:
                probes[1]()
            if message==args.updates and mark:
                mark()
        collect(sock, time.monotonic_ns() + args.feedback_wait_ms * 1_000_000, coflow, packets)
        for batch in deferred or ():
            write_batch(*batch)
        writer = csv.DictWriter(report, REPORT_FIELDS, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(packets.values())
    for receiver in range(receivers):
        count = sum(row['receiver'] == receiver and row['status'] == 'received'
                    for row in packets.values())
        attempted = sum(row['receiver'] == receiver for row in packets.values())
        print(f'client {receiver}: {count}/{attempted} receipts',
              file=sys.stderr if live_plan else sys.stdout)


def receive_packet(sock, kernel):
    if not kernel:
        payload, peer = sock.recvfrom(2048)
        return payload, peer, time.time_ns()
    payload, ancillary, flags, peer = sock.recvmsg(2048, socket.CMSG_SPACE(TIMESPEC.size))
    if flags & socket.MSG_TRUNC:
        return b'', peer, 0
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == RX_TIMESTAMP_OPTION:
            sec, ns = TIMESPEC.unpack_from(data)
            return payload, peer, sec * 1_000_000_000 + ns
    raise RuntimeError('Linux RX timestamp is missing')


def realtime_offset():
    before = time.monotonic_ns()
    wall = time.time_ns()
    return wall - time.monotonic_ns(), wall - before


def client(args):
    kernel = sys.platform.startswith('linux')
    if args.duration_s is not None and args.duration_s <= 0:
        raise ValueError('client duration must be positive')
    metadata_path = Path(args.output).with_suffix('.capture.json')
    if metadata_path.exists():
        raise ValueError(f'capture metadata already exists: {metadata_path}')
    with open(args.output, 'x', newline='', encoding='utf-8', buffering=1) as report, \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        writer = csv.writer(report)
        clock_map = getattr(args, 'clock_map', False)
        extra = ('rx_mono_low_ns', 'rx_mono_high_ns') if clock_map else ()
        access = getattr(args, 'access_capture', False)
        if access:
            extra += ('target_sink_ns', 'app_access_mono_ns')
        observe = getattr(args, 'observe_access', False)
        if observe:
            extra += ('payload_visible_mono_ns',)
        writer.writerow(('coflow_id', 'message_id', 'receiver', 'packet_index',
                         'planned_hold_us', 'client_rx_ns', 'timestamp_source') + extra)
        if kernel:
            sock.setsockopt(socket.SOL_SOCKET, RX_TIMESTAMP_OPTION, 1)
        data_port = getattr(args, 'data_port', PORT)
        sock.bind((args.bind, data_port))
        sock.settimeout(0.2)
        metadata = dict(schema_version=1, receiver=args.receiver,
                        capture_start_ns=time.time_ns(), capture_end_ns=None,
                        timestamp_source='kernel_rx' if kernel else 'userspace_rx',
                        status='running', receipt_send_errors=0)
        metadata_path.write_text(json.dumps(metadata, indent=2), encoding='utf-8')
        stop = None if args.duration_s is None else time.monotonic() + args.duration_s
        prior_offset = realtime_offset() if clock_map else None
        pending = []
        def deliver(row, peer, receipt, target, visible):
            # First instruction at the local application callback, after any buffer wait.
            now = time.monotonic_ns()
            writer.writerow(row + ((target, now) if access else ()) + ((visible,) if observe else ()))
            try:
                sock.sendto(receipt, peer)
            except OSError:
                metadata['receipt_send_errors'] += 1
        print(f'client {args.receiver} listening on {args.bind}:{data_port}', flush=True)
        try:
            while stop is None or time.monotonic() < stop:
                if access:
                    while pending and pending[0][0] <= time.monotonic_ns():
                        target, row, peer, receipt, visible = heapq.heappop(pending)
                        deliver(row, peer, receipt, target, visible)
                    wait = min(.2, max(0, (pending[0][0]-time.monotonic_ns())/1e9)) if pending else .2
                    if not select.select([sock], [], [], wait)[0]:
                        continue
                try:
                    payload, peer, rx_ns = receive_packet(sock, kernel)
                    visible = time.monotonic_ns() if observe else None
                except (socket.timeout, TimeoutError):
                    continue
                if len(payload) != DATA.size + 64:
                    continue
                magic, coflow, message, hold, index, count, receiver, receivers, ref, version = DATA.unpack_from(payload)
                if (magic != DATA_MAGIC or version != 1 or not 2 <= receivers <= MAX_RECEIVERS or
                        max(ref, receiver) >= receivers or
                        receiver != args.receiver or not 0 <= index < count <= 64):
                    continue
                # Persist reception before returning feedback, which can fail independently.
                bounds = ()
                if clock_map:
                    offset = realtime_offset()
                    consistent = max(prior_offset[0], offset[0]) <= min(prior_offset[1], offset[1])
                    bounds = (rx_ns - max(prior_offset[1], offset[1]),
                              rx_ns - min(prior_offset[0], offset[0])) if consistent else ('', '')
                    prior_offset = offset
                row = (coflow, message, receiver, index, hold, rx_ns,
                       'kernel_rx' if kernel else 'userspace_rx') + bounds
                receipt = RECEIPT.pack(RECEIPT_MAGIC, coflow, message, receiver, index, hold, rx_ns, int(kernel))
                target = 0
                if access:
                    tag, target = ACCESS.unpack_from(payload, DATA.size)
                    if tag not in (b'ACC1', b'DDP1'):
                        continue
                    if tag == b'DDP1':
                        late = 2
                        if target and bounds and bounds[0] != '':
                            if bounds[0] > target:
                                late = 1
                            elif bounds[1] <= target:
                                late = 0
                        receipt += bytes([late])
                    if target > time.monotonic_ns():
                        heapq.heappush(pending, (target, row, peer, receipt, visible))
                        continue
                deliver(row, peer, receipt, target, visible)
        except KeyboardInterrupt:
            pass
        except Exception:
            metadata['status'] = 'failed'
            raise
        finally:
            report.flush()
            metadata['capture_end_ns'] = time.time_ns()
            if metadata['status'] == 'running':
                metadata['status'] = 'closed'
            temporary = metadata_path.with_suffix('.tmp')
            temporary.write_text(json.dumps(metadata, indent=2), encoding='utf-8')
            temporary.replace(metadata_path)


def merge(args):
    with open(args.receipts, newline='', encoding='utf-8') as receipts:
        rows = list(csv.DictReader(receipts))
    if not rows:
        raise ValueError('empty receipt report')
    coflow = int(rows[0]['coflow_id'])
    events = {}
    marker = f'disco dev={args.interface} coflow={coflow} '
    with open(args.kernel_log, encoding='utf-8', errors='replace') as log:
        for line in log:
            if marker not in line:
                continue
            fields = line.split(marker, 1)[1].split()
            event = {key: int(value) for key, value in (field.split('=', 1) for field in fields)}
            key = (event['message'], event['receiver'], event['index'])
            if key in events:
                raise ValueError(f'duplicate dequeue trace for {key}')
            events[key] = event

    extra = ('qdisc_trace_status', 'qdisc_assigned_hold_us', 'dequeue_from_anchor_us',
             'dequeue_lateness_us')
    matched = mismatched = 0
    with open(args.output, 'x', newline='', encoding='utf-8') as report:
        writer = csv.DictWriter(report, REPORT_FIELDS + extra)
        writer.writeheader()
        for row in rows:
            key = tuple(int(row[key]) for key in ('message_id', 'receiver', 'packet_index'))
            event = events.get(key)
            row['qdisc_trace_status'] = 'missing'
            if event is not None:
                matched += 1
                anchor = event['ref_dequeue_ns']
                eligible, dequeued = event['eligible_ns'], event['dequeue_ns']
                hold = int(row['planned_hold_us'])
                reference_receiver = int(row['reference_receiver'])
                reference = events.get((key[0], reference_receiver, 0))
                assigned_ns = 0 if key[1] == reference_receiver else eligible - anchor
                valid = (reference is not None and anchor == reference['dequeue_ns'] and
                         anchor > 0 and event['hold_us'] == hold and
                         assigned_ns == hold * 1000 and dequeued >= max(anchor, eligible))
                mismatched += not valid
                row.update(qdisc_trace_status='verified' if valid else 'mismatch',
                           qdisc_assigned_hold_us=assigned_ns / 1000,
                           dequeue_from_anchor_us=(dequeued - anchor) / 1000,
                           dequeue_lateness_us=(dequeued - eligible) / 1000)
            writer.writerow(row)
    print(f'matched {matched}/{len(rows)} packets with {args.interface} qdisc trace')
    if matched != len(rows) or mismatched:
        raise ValueError(f'{len(rows) - matched} missing and {mismatched} mismatched trace rows; '
                         'see the merged CSV')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    sender = commands.add_parser('server')
    sender.add_argument('--clients', nargs='+', required=True, metavar='IP')
    sender.add_argument('--path-us', type=int, nargs='+', required=True, metavar='US')
    sender.add_argument('--mode', choices=('fq', 'disco'), default='disco')
    sender.add_argument('--interface', default='enp0s3')
    sender.add_argument('--qdisc-parent', help='HTB class used by a rate-limited local run')
    sender.add_argument('--source', default='10.0.2.15')
    sender.add_argument('--bucket-us', type=int, default=1000)
    sender.add_argument('--updates', type=int, default=24)
    sender.add_argument('--packets', type=int, default=3)
    sender.add_argument('--interval-ms', type=int, default=40)
    sender.add_argument('--feedback-wait-ms', type=int, default=1500)
    sender.add_argument('--manifest', help='default: receipt output with .manifest.csv suffix')
    receiver = commands.add_parser('client')
    receiver.add_argument('--receiver', type=int, choices=range(MAX_RECEIVERS), required=True)
    receiver.add_argument('--bind', required=True)
    receiver.add_argument('--duration-s', type=float, help='stop automatically after this duration')
    receiver.add_argument('--clock-map', action='store_true',
                          help='also map kernel RX timestamps into the receiver monotonic clock')
    receiver.add_argument('--access-capture', action='store_true')
    receiver.add_argument('--observe-access', action='store_true', help='timestamp payload visibility at socket read')
    join = commands.add_parser('merge')
    join.add_argument('--interface', default='enp0s3')
    join.add_argument('--receipts', required=True)
    join.add_argument('--kernel-log', required=True)
    for command in (sender, receiver):
        command.add_argument('--data-port', type=int, default=PORT)
    for command in (sender, receiver, join):
        command.add_argument('--output', required=True)
    args = parser.parse_args()
    try:
        {'server': server, 'client': client, 'merge': merge}[args.command](args)
    except KeyboardInterrupt:
        pass
    except OSError as error:
        code = errno.EADDRINUSE if args.command == 'client' and error.errno == errno.EADDRINUSE else 1
        parser.exit(code, f'{error}\n')
    except (ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
