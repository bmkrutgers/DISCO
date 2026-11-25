"""Three trusted UDP receivers for the DISCO egress qdisc."""

import argparse
import csv
import ipaddress
import json
from pathlib import Path
import secrets
import select
import socket
import struct
import subprocess
import sys
import time


DATA = struct.Struct('!IIQIHHBBBB')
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
        if route.get('gateway') != '10.237.0.2':
            raise ValueError(f'Expected DISCO router as next hop: {route}')
        if route.get('dev') != args.interface or route.get('type') == 'local':
            raise ValueError(f'{client} does not egress through {args.interface}: {route}')



def plan(path_us, bucket_us, mode):
    if not 1 <= bucket_us <= 500_000 or any(value < 0 for value in path_us):
        raise ValueError('use nonnegative path delays and a bucket width in 1..500000 us')
    rounded = [(value + bucket_us // 2) // bucket_us * bucket_us for value in path_us]
    reference = max(range(3), key=rounded.__getitem__)
    holds = [rounded[reference] - delay for delay in rounded] if mode == 'disco' else [0] * 3
    if max(holds) > 500_000:
        raise ValueError('maximum hold exceeds the qdisc limit of 500000 us')
    return reference, holds


def collect_receipts(sock, until_ns, coflow, packets):
    while (remaining := until_ns - time.monotonic_ns()) > 0:
        readable, _, _ = select.select([sock], [], [], remaining / 1e9)
        if not readable:
            break
        payload, peer = sock.recvfrom(RECEIPT.size + 1)
        ack_ns = time.monotonic_ns()
        if len(payload) != RECEIPT.size:
            continue
        magic, ack_coflow, message, receiver, index, hold, rx_ns, source = RECEIPT.unpack(payload)
        packet = packets.get((message, receiver, index))
        if (magic != RECEIPT_MAGIC or ack_coflow != coflow or source not in (0, 1) or
                not rx_ns or packet is None or packet['status'] != 'missing' or
                peer != (packet['client_ip'], PORT) or hold != packet['planned_hold_us']):
            continue
        packet.update(client_rx_ns=rx_ns, timestamp_source='kernel_rx' if source else 'userspace_rx',
                      feedback_rtt_us=(ack_ns - packet['_send_mono_ns']) / 1000, status='received')


def server(args):
    args.clients = [str(ipaddress.IPv4Address(ip)) for ip in args.clients]
    args.source = str(ipaddress.IPv4Address(args.source))
    if len(set(args.clients)) != 3:
        raise ValueError('each client needs a distinct destination IPv4 address')
    if not 1 <= args.updates <= 1000 or not 1 <= args.packets <= 64 or args.interval_ms < 1:
        raise ValueError('use 1..1000 updates, 1..64 packets, and a positive interval')
    if args.feedback_wait_ms < 1:
        raise ValueError('feedback wait must be positive')
    reference, holds = plan(args.path_us, args.bucket_us, args.mode)
    verify_egress(args)
    coflow = secrets.randbelow(2**32 - 1) + 1
    packets = {}
    manifest_path = args.manifest or str(Path(args.output).with_suffix('.manifest.csv'))
    if Path(manifest_path).resolve() == Path(args.output).resolve():
        raise ValueError('manifest and receipt output paths must differ')
    with open(manifest_path, 'x', newline='', encoding='utf-8', buffering=1) as manifest_file, \
            open(args.output, 'x', newline='', encoding='utf-8') as report, \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        manifest = csv.DictWriter(manifest_file, MANIFEST_FIELDS)
        manifest.writeheader()
        sock.bind((args.source, 0))
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1_048_576)
        print(f'{args.mode} coflow={coflow} source={sock.getsockname()} '
              f'reference={reference} holds_us={holds}', flush=True)
        start = time.monotonic_ns()
        for message in range(1, args.updates + 1):
            due = start + (message - 1) * args.interval_ms * 1_000_000
            collect_receipts(sock, due, coflow, packets)
            generated_ns = time.time_ns()
            for receiver in range(3):
                manifest.writerow(dict(coflow_id=coflow, message_id=message,
                                       generated_ns=generated_ns, receiver=receiver,
                                       packet_count=args.packets, reference_receiver=reference,
                                       planned_hold_us=holds[receiver]))
            for receiver, ip in enumerate(args.clients):
                for index in range(args.packets):
                    header = DATA.pack(DATA_MAGIC, coflow, message, holds[receiver], index,
                                       args.packets, receiver, 3, reference, 1)
                    packet = dict(coflow_id=coflow, message_id=message, receiver=receiver,
                                  packet_index=index, client_ip=ip, reference_receiver=reference,
                                  planned_hold_us=holds[receiver], server_send_ns=time.time_ns(),
                                  _send_mono_ns=time.monotonic_ns(), status='missing')
                    sock.sendto(header + bytes(64), (ip, PORT))
                    packets[message, receiver, index] = packet
        collect_receipts(sock, time.monotonic_ns() + args.feedback_wait_ms * 1_000_000,
                         coflow, packets)
        writer = csv.DictWriter(report, REPORT_FIELDS, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(packets.values())
    for receiver in range(3):
        count = sum(row['receiver'] == receiver and row['status'] == 'received'
                    for row in packets.values())
        print(f'client {receiver}: {count}/{args.updates * args.packets} receipts')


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
        writer.writerow(('coflow_id', 'message_id', 'receiver', 'packet_index',
                         'planned_hold_us', 'client_rx_ns', 'timestamp_source'))
        if kernel:
            sock.setsockopt(socket.SOL_SOCKET, RX_TIMESTAMP_OPTION, 1)
        sock.bind((args.bind, PORT))
        sock.settimeout(0.2)
        metadata = dict(schema_version=1, receiver=args.receiver,
                        capture_start_ns=time.time_ns(), capture_end_ns=None,
                        timestamp_source='kernel_rx' if kernel else 'userspace_rx',
                        status='running', receipt_send_errors=0)
        metadata_path.write_text(json.dumps(metadata, indent=2), encoding='utf-8')
        stop = None if args.duration_s is None else time.monotonic() + args.duration_s
        print(f'client {args.receiver} listening on {args.bind}:{PORT}', flush=True)
        try:
            while stop is None or time.monotonic() < stop:
                try:
                    payload, peer, rx_ns = receive_packet(sock, kernel)
                except (socket.timeout, TimeoutError):
                    continue
                if len(payload) != DATA.size + 64:
                    continue
                magic, coflow, message, hold, index, count, receiver, receivers, ref, version = DATA.unpack_from(payload)
                if (magic != DATA_MAGIC or version != 1 or receivers != 3 or ref >= 3 or
                        receiver != args.receiver or not 0 <= index < count <= 64):
                    continue
                # Persist reception before returning feedback, which can fail independently.
                writer.writerow((coflow, message, receiver, index, hold, rx_ns,
                                 'kernel_rx' if kernel else 'userspace_rx'))
                try:
                    sock.sendto(RECEIPT.pack(RECEIPT_MAGIC, coflow, message, receiver, index,
                                             hold, rx_ns, int(kernel)), peer)
                except OSError:
                    metadata['receipt_send_errors'] += 1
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
    sender.add_argument('--clients', nargs=3, required=True, metavar='IP')
    sender.add_argument('--path-us', type=int, nargs=3, required=True, metavar='US')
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
    receiver.add_argument('--receiver', type=int, choices=(0, 1, 2), required=True)
    receiver.add_argument('--bind', required=True)
    receiver.add_argument('--duration-s', type=float, help='stop automatically after this duration')
    join = commands.add_parser('merge')
    join.add_argument('--interface', default='enp0s3')
    join.add_argument('--receipts', required=True)
    join.add_argument('--kernel-log', required=True)
    for command in (sender, receiver, join):
        command.add_argument('--output', required=True)
    args = parser.parse_args()
    try:
        {'server': server, 'client': client, 'merge': merge}[args.command](args)
    except KeyboardInterrupt:
        pass
    except (ValueError, OSError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
