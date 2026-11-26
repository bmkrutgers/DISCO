"""Run FQ and DISCO with three receivers inside one Linux VM.

Run from the DISCO directory after building sch_disco.ko:
    sudo python3 run_local.py --output local-run-01
"""

import argparse
from contextlib import ExitStack
import csv
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2] if HERE.name == "sender" and HERE.parent.name == "components" else HERE
SENDER_IP = '10.237.0.1'
ROUTER_IP = '10.237.0.2'
PATH_MS = (15, 30, 50)
CLIENT_IPS = tuple(f'10.237.{i + 1}.2' for i in range(len(PATH_MS)))
MODULE = PROJECT / 'sch_disco.ko'


def run(*command, capture=False):
    return subprocess.run(command, check=True, text=True, capture_output=capture).stdout


def cleanup(*command):
    result = subprocess.run(command, check=False)
    if result.returncode:
        print(f'Cleanup failed: {" ".join(command)}', file=sys.stderr)


def in_namespace(namespace, *command):
    return ('ip', 'netns', 'exec', namespace, *command)


def link_up(namespace, interface, address):
    run('ip', '-n', namespace, 'address', 'add', address + '/30', 'dev', interface)
    run('ip', '-n', namespace, 'link', 'set', interface, 'up')


def setup_network(stack, sender, router, receivers, path_ms=PATH_MS):
    for namespace in (sender, router, *receivers):
        run('ip', 'netns', 'add', namespace)
        stack.callback(cleanup, 'ip', 'netns', 'del', namespace)
        run('ip', '-n', namespace, 'link', 'set', 'lo', 'up')

    run('ip', '-n', sender, 'link', 'add', 'tx0', 'type', 'veth',
        'peer', 'name', 'in0', 'netns', router)
    link_up(sender, 'tx0', SENDER_IP)
    link_up(router, 'in0', ROUTER_IP)
    run('ip', '-n', sender, 'route', 'add', 'default', 'via', ROUTER_IP)
    run(*in_namespace(router, 'sysctl', '-qw', 'net.ipv4.ip_forward=1'))

    for index, (receiver, address, delay) in enumerate(zip(receivers, CLIENT_IPS, path_ms)):
        interface = f'out{index}'
        gateway = f'10.237.{index + 1}.1'
        run('ip', '-n', router, 'link', 'add', interface, 'type', 'veth',
            'peer', 'name', 'rx0', 'netns', receiver)
        link_up(router, interface, gateway)
        link_up(receiver, 'rx0', address)
        run('ip', '-n', receiver, 'route', 'add', 'default', 'via', gateway)
        run(*in_namespace(router, 'tc', 'qdisc', 'add', 'dev', interface,
                          'root', 'netem', 'delay', f'{delay}ms'))
        run(*in_namespace(sender, 'ping', '-q', '-c', '1', '-W', '2', address), capture=True)


def stop_client(process):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    return process.returncode


def wait_for_clients(processes, captures):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if any(process.poll() is not None for process in processes):
            break
        if all(path.is_file() for path in captures):
            return
        time.sleep(0.02)
    raise RuntimeError('A receiver failed to start. See client*.log in the arm directory.')


def save_trace(manifest, output):
    with manifest.open(newline='', encoding='utf-8') as stream:
        coflow = next(csv.DictReader(stream))['coflow_id']
    marker = f'disco dev=tx0 coflow={coflow} '
    records = [line for line in run('dmesg', capture=True).splitlines() if marker in line]
    output.write_text(''.join(line + '\n' for line in records), encoding='utf-8')


def run_arm(mode, output, sender, receivers):
    output.mkdir()
    client_csvs = [output / f'client{i}.csv' for i in range(len(receivers))]
    manifest = output / 'receipts.manifest.csv'
    summary_path = output / 'metrics.json'
    trace_args = []
    with ExitStack() as stack:
        port = 49002 if mode == 'disco' else 0
        run('insmod', str(MODULE), f'disco_port={port}', 'disco_bucket_us=1000',
            f'disco_trace={int(mode == "disco")}')
        stack.callback(cleanup, 'rmmod', 'sch_disco')
        run(*in_namespace(sender, 'tc', 'qdisc', 'add', 'dev', 'tx0', 'root', 'disco'))
        stack.callback(cleanup, *in_namespace(sender, 'tc', 'qdisc', 'del', 'dev', 'tx0', 'root'))

        processes = []
        for index, (namespace, address, path) in enumerate(zip(receivers, CLIENT_IPS, client_csvs)):
            log = stack.enter_context(path.with_suffix('.log').open('w', encoding='utf-8'))
            process = subprocess.Popen(
                in_namespace(namespace, sys.executable, str(PROJECT / 'disco_udp.py'), 'client',
                             '--receiver', str(index), '--bind', address, '--output', str(path)),
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            stack.callback(stop_client, process)
            processes.append(process)
        wait_for_clients(processes, [path.with_suffix('.capture.json') for path in client_csvs])

        run(*in_namespace(sender, sys.executable, str(PROJECT / 'disco_udp.py'), 'server',
                          '--interface', 'tx0', '--source', SENDER_IP, '--clients', *CLIENT_IPS,
                          '--path-us', *(str(ms * 1000) for ms in PATH_MS), '--mode', mode,
                          '--output', str(output / 'receipts.csv'), '--manifest', str(manifest)))
        for process in processes:
            if stop_client(process):
                raise RuntimeError('A receiver capture failed to close. See client*.log.')

        stats = run(*in_namespace(sender, 'tc', '-s', 'qdisc', 'show', 'dev', 'tx0'), capture=True)
        (output / 'qdisc.txt').write_text(stats, encoding='utf-8')
        if mode == 'disco':
            trace = output / 'dequeue.log'
            save_trace(manifest, trace)
            trace_args = ['--kernel-log', str(trace), '--interface', 'tx0']

    run(sys.executable, str(PROJECT / 'mode2_metrics.py'), '--manifest', str(manifest),
        '--clients', *(str(path) for path in client_csvs), '--clock-error-us', '0',
        '--output', str(summary_path), *trace_args, capture=True)
    return json.loads(summary_path.read_text(encoding='utf-8'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path, help='new output directory')
    args = parser.parse_args()
    if sys.platform != 'linux' or os.geteuid() != 0:
        parser.exit(1, 'Run this from the Ubuntu VM with sudo.\n')
    if not MODULE.is_file():
        parser.exit(1, 'Run make in the DISCO directory first.\n')
    if Path('/sys/module/sch_disco').exists():
        parser.exit(1, 'sch_disco is already loaded. Detach it from the previous experiment and unload it first.\n')

    prefix = f'disco-local-{os.getpid()}'
    sender, router = f'{prefix}-tx', f'{prefix}-rtr'
    receivers = tuple(f'{prefix}-rx{i}' for i in range(len(PATH_MS)))
    output = args.output.resolve()
    try:
        output.mkdir()
        with ExitStack() as stack:
            setup_network(stack, sender, router, receivers)
            summaries = {mode: run_arm(mode, output / mode, sender, receivers)
                         for mode in ('fq', 'disco')}
        for mode, summary in summaries.items():
            dws = summary['dws_ns']['p50']
            oml = summary['oml_ns']['p50']
            late = summary['first_packet_dequeue_lateness_ns']['p50']
            print(f'{mode}: complete={summary["complete_messages"]}/{summary["generated_messages"]}, '
                  f'p50 DWS={dws} ns, p50 OML={oml} ns, p50 dequeue lateness={late} ns')
        disco = summaries['disco']
        if (any(summary['complete_delivery_ratio'] != 1 for summary in summaries.values()) or
                any(disco[key] for key in ('missing_trace_groups', 'invalid_trace_groups',
                                           'early_dequeue_groups'))):
            raise RuntimeError(f'Smoke check found incomplete delivery or trace issues. See {output}.')
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
