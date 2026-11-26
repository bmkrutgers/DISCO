"""Collect the local DISCO CDF campaign or its follow-up controls."""

import argparse
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


from experiments.layout import ROOT as PROJECT
ARMS = ('fq', 'disco', 'disco-idle')
CONTROLS = ('fq-equal', 'disco-untraced')


def run_case(output, arm, seed, simulator):
    mode = 'fq' if arm in ('fq', 'fq-equal') else 'disco'
    output.parent.mkdir(parents=True, exist_ok=True)
    receiver_log = output.with_suffix('.receivers.log')
    print(f'Starting {output} ({mode}, seed {seed})', flush=True)
    with receiver_log.open('x', encoding='utf-8') as log:
        receiver_command = [sys.executable, str(PROJECT / 'setup_receivers.py'), '--output', str(output)]
        if arm == 'fq-equal':
            receiver_command += ['--path-ms', '50', '50', '50']
        receiver = subprocess.Popen(receiver_command, stdout=log, stderr=subprocess.STDOUT,
                                    start_new_session=True)
        try:
            deadline = time.monotonic() + 30
            while not (output / 'topology.json').is_file():
                if receiver.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f'Receivers failed to start. See {receiver_log}.')
                time.sleep(0.1)
            qdisc_command = [sys.executable, str(PROJECT / 'setup_qdisc.py'), '--run', str(output),
                             '--mode', mode, '--link-mbps', '100']
            if arm == 'disco-untraced':
                qdisc_command.append('--no-trace')
            subprocess.run(qdisc_command, check=True)
            command = [sys.executable, str(PROJECT / 'run_sender.py'), '--run', str(output),
                       '--updates', '1000']
            if arm != 'disco-idle':
                command += ['--cross-traffic', '--simulator-dir', str(simulator),
                            '--cross-seed', str(seed)]
            subprocess.run(command, check=True)
            if receiver.wait(timeout=15):
                raise RuntimeError(f'Receiver cleanup failed. See {receiver_log}.')
        finally:
            if receiver.poll() is None:
                if (output / 'topology.json').is_file():
                    (output / 'stop-receivers').touch()
                else:
                    receiver.send_signal(signal.SIGINT)
                try:
                    receiver.wait(timeout=15)
                except subprocess.TimeoutExpired as error:
                    raise RuntimeError(f'Receiver cleanup timed out. See {receiver_log}.') from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--simulator-dir', required=True, type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--controls', action='store_true', help='run equal-delay FQ and untraced DISCO')
    args = parser.parse_args()
    if sys.platform != 'linux' or os.geteuid() != 0:
        parser.error('Run this from the Ubuntu VM with sudo.')
    simulator = args.simulator_dir.resolve()
    for program in ('client', 'server'):
        if not os.access(simulator / 'bin' / program, os.X_OK):
            parser.error(f'Build the CAIDA simulator in the VM first. Missing bin/{program} in {simulator}.')
    if not (simulator / 'flow_size_dist.txt').is_file():
        parser.error(f'Missing CAIDA flow_size_dist.txt in {simulator}.')
    arms = CONTROLS if args.controls else ARMS
    default_output = 'local-cdf-controls-01' if args.controls else 'local-cdf-01'
    output = (args.output or Path(default_output)).resolve()
    try:
        output.mkdir(parents=True)
        for index in range(3):
            offset = index % len(arms)
            for arm in arms[offset:] + arms[:offset]:
                run_case(output / arm / f'r{index + 1}', arm, 42 + index, simulator)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f'{error}\n')
    count = 'six' if args.controls else 'nine'
    print(f'All {count} runs completed in {output}.', flush=True)


if __name__ == '__main__':
    main()
