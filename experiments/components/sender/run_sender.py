"""Send and score a local run after receivers and qdisc are ready."""

import argparse
from contextlib import contextmanager, nullcontext
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, Thread
import time

from cross_traffic import DEFAULT_SIMULATOR, run_with_cross_traffic
from run_local import CLIENT_IPS, PATH_MS, PROJECT, SENDER_IP, in_namespace, run


@contextmanager
def collect_dequeues(interface='tx0'):
    """Read new kernel records during the run before the log ring wraps."""
    fd = os.open('/dev/kmsg', os.O_RDONLY | os.O_NONBLOCK)
    records = []
    errors = []
    stop = Event()
    prefix = tuple(f'disco dev={interface} {key}='.encode('ascii') for key in ('coflow', 'probe_round', 'batch_beacon', 'scheduled_probe'))

    def read_records():
        while True:
            finished = stop.is_set()
            try:
                record = os.read(fd, 8192)
            except BlockingIOError:
                if finished:
                    return
                stop.wait(0.025)
                continue
            except OSError as error:
                errors.append(error)
                return
            _, _, message = record.partition(b';')
            if message.startswith(prefix):
                records.append(message.split(b'\n', 1)[0] + b'\n')

    try:
        os.lseek(fd, 0, os.SEEK_END)
        reader = Thread(target=read_records)
        reader.start()
        try:
            yield records
        finally:
            stop.set()
            reader.join()
        if errors:
            raise RuntimeError(f'Kernel dequeue trace could not be captured: {errors[0]}')
    finally:
        os.close(fd)


def send_and_score(output, args):
    topology = json.loads((output / 'topology.json').read_text(encoding='utf-8'))
    sender = topology['sender']
    qdisc = json.loads((output / 'qdisc.json').read_text(encoding='utf-8'))
    mode = qdisc['mode']
    path_ms = topology.get('path_ms', PATH_MS)
    trace_enabled = qdisc.get('trace', mode == 'disco')
    client_csvs = [output / f'client{i}.csv' for i in range(len(CLIENT_IPS))]
    for path in client_csvs:
        capture = json.loads(path.with_suffix('.capture.json').read_text(encoding='utf-8'))
        if capture['status'] != 'running':
            raise RuntimeError(f'{path.name} is no longer capturing. See the receiver log.')

    manifest = output / 'receipts.manifest.csv'
    command = in_namespace(sender, sys.executable, str(PROJECT / 'disco_udp.py'), 'server',
                           '--interface', 'tx0', '--source', SENDER_IP, '--clients', *CLIENT_IPS,
                           '--path-us', *(str(ms * 1000) for ms in path_ms), '--mode', mode,
                           '--updates', str(args.updates), '--output', str(output / 'receipts.csv'),
                           '--manifest', str(manifest))
    if 'qdisc_parent' in qdisc:
        command += ('--qdisc-parent', qdisc['qdisc_parent'])
    if args.cross_traffic and 'link_mbps' not in qdisc:
        raise ValueError('Set up this run with setup_qdisc.py --link-mbps first.')
    config = dict(path_ms=path_ms, updates=args.updates, cross_traffic=args.cross_traffic)
    (output / 'run_config.json').write_text(json.dumps(config, indent=2) + '\n', encoding='utf-8')
    with collect_dequeues() if trace_enabled else nullcontext([]) as records:
        if args.cross_traffic:
            run_with_cross_traffic(output, sender, topology['router'], command, manifest,
                                   args.simulator_dir.resolve(), qdisc['link_mbps'],
                                   args.cross_load_mbps, args.cross_seed)
        else:
            run(*command)
    stats = run(*in_namespace(sender, 'tc', '-s', 'qdisc', 'show', 'dev', 'tx0'), capture=True)
    (output / 'qdisc.txt').write_text(stats, encoding='utf-8')
    trace_args = []
    if trace_enabled:
        trace = output / 'dequeue.log'
        with manifest.open(encoding='utf-8', newline='') as stream:
            coflow = next(csv.DictReader(stream))['coflow_id']
        marker = f'disco dev=tx0 coflow={coflow} '.encode('ascii')
        trace.write_bytes(b''.join(record for record in records if record.startswith(marker)))
        trace_args = ['--kernel-log', str(trace), '--interface', 'tx0']

    (output / 'stop-receivers').touch(exist_ok=False)
    deadline = time.monotonic() + 15
    while not (output / 'captures.closed').is_file():
        if time.monotonic() >= deadline:
            raise RuntimeError('Captures did not close. Check the receiver terminal and client*.log.')
        time.sleep(0.05)

    metrics = output / 'metrics.json'
    run(sys.executable, str(PROJECT / 'mode2_metrics.py'), '--manifest', str(manifest),
        '--clients', *(str(path) for path in client_csvs), '--clock-error-us', '0',
        '--output', str(metrics), *trace_args)
    print(f'Results written to {metrics}.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True, type=Path)
    parser.add_argument('--updates', type=int, default=24)
    parser.add_argument('--cross-traffic', action='store_true', help='run the existing CAIDA TCP workload')
    parser.add_argument('--simulator-dir', type=Path, default=DEFAULT_SIMULATOR)
    parser.add_argument('--cross-load-mbps', type=int, default=0,
                        help='CAIDA target load on a shaped run, with 0 for back-to-back requests')
    parser.add_argument('--cross-seed', type=int, default=42)
    args = parser.parse_args()
    if not 1 <= args.updates <= 1000:
        parser.error('--updates must be in 1..1000')
    if args.cross_load_mbps < 0 or not 1 <= args.cross_seed <= 16_000_000:
        parser.error('use a nonnegative cross load and a seed in 1..16000000')
    if sys.platform != 'linux' or os.geteuid() != 0:
        parser.exit(1, 'Run this from the Ubuntu VM with sudo.\n')
    try:
        send_and_score(args.run.resolve(), args)
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
