"""Set up the local network and keep the three receiver captures running."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from run_local import (CLIENT_IPS, PATH_MS, PROJECT, cleanup, in_namespace, setup_network,
                       stop_client, wait_for_clients)


def start_receivers(output, sender, router, receivers, path_ms):
    with ExitStack() as clients:
        processes, captures = [], []
        for receiver, (namespace, address) in enumerate(zip(receivers, CLIENT_IPS)):
            csv = output / f'client{receiver}.csv'
            log = clients.enter_context(csv.with_suffix('.log').open('w', encoding='utf-8'))
            process = subprocess.Popen(
                in_namespace(namespace, sys.executable, str(PROJECT / 'disco_udp.py'), 'client',
                             '--receiver', str(receiver), '--bind', address, '--output', str(csv)),
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            clients.callback(stop_client, process)
            processes.append(process)
            captures.append(csv.with_suffix('.capture.json'))

        wait_for_clients(processes, captures)
        ready = output / 'topology.tmp'
        ready.write_text(json.dumps({'sender': sender, 'router': router, 'path_ms': path_ms}),
                         encoding='utf-8')
        ready.replace(output / 'topology.json')
        print(f'Three receivers ready in {output}. Set up the qdisc in another terminal.', flush=True)
        try:
            while not (output / 'stop-receivers').exists():
                if any(process.poll() is not None for process in processes):
                    raise RuntimeError(f'A receiver exited early. See {output}/client*.log.')
                time.sleep(0.1)
        except KeyboardInterrupt:
            pass

        failures = [receiver for receiver, process in enumerate(processes) if stop_client(process)]
        if failures:
            raise RuntimeError(f'Receivers {failures} failed to close. See {output}/client*.log.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path, help='new run directory')
    parser.add_argument('--path-ms', type=int, nargs=len(CLIENT_IPS), default=PATH_MS)
    args = parser.parse_args()
    if any(delay < 0 for delay in args.path_ms):
        parser.error('Path delays must be nonnegative.')
    if sys.platform != 'linux' or os.geteuid() != 0:
        parser.exit(1, 'Run this from the Ubuntu VM with sudo.\n')

    output = args.output.resolve()
    prefix = f'disco-receivers-{os.getpid()}'
    sender, router = f'{prefix}-tx', f'{prefix}-rtr'
    receivers = tuple(f'{prefix}-rx{i}' for i in range(len(CLIENT_IPS)))
    try:
        output.mkdir(parents=True)
        with ExitStack() as network:
            setup_network(network, sender, router, receivers, args.path_ms)
            try:
                start_receivers(output, sender, router, receivers, args.path_ms)
            finally:
                if (output / 'qdisc.json').is_file():
                    cleanup(*in_namespace(sender, 'tc', 'qdisc', 'del', 'dev', 'tx0', 'root'))
                    cleanup('rmmod', 'sch_disco')
        (output / 'captures.closed').touch()
        print(f'Receiver captures closed in {output}.', flush=True)
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
