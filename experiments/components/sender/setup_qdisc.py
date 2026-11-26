"""Attach the chosen qdisc mode to a running local receiver setup."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from run_local import MODULE, cleanup, in_namespace, run


def configure(output, mode, link_mbps=None, no_trace=False):
    sender = json.loads((output / 'topology.json').read_text(encoding='utf-8'))['sender']
    state = output / 'qdisc.json'
    if state.exists():
        raise ValueError('This run already has a qdisc. Start a fresh receiver run to change modes.')
    if link_mbps is not None and link_mbps < 1:
        raise ValueError('--link-mbps must be positive.')
    if not MODULE.is_file():
        raise ValueError('Build sch_disco.ko with make first.')
    if Path('/sys/module/sch_disco').exists():
        raise ValueError('sch_disco is already loaded. Finish the earlier experiment before starting this one.')
    run(*in_namespace(sender, 'ip', 'link', 'show', 'dev', 'tx0'), capture=True)
    disco = mode == 'disco'
    trace = disco and not no_trace
    run('insmod', str(MODULE), f'disco_port={49002 if disco else 0}',
        'disco_bucket_us=1000', f'disco_trace={int(trace)}')
    attached = False
    try:
        tx = in_namespace(sender, 'tc')
        if link_mbps is None:
            run(*tx, 'qdisc', 'add', 'dev', 'tx0', 'root', 'disco')
            attached = True
        else:
            # Prevent a single large TCP GSO skb from consuming many packets' service.
            run(*in_namespace(sender, 'ethtool', '-K', 'tx0', 'tso', 'off', 'gso', 'off'))
            rate = f'{link_mbps}mbit'
            run(*tx, 'qdisc', 'add', 'dev', 'tx0', 'root', 'handle', '1:', 'htb', 'default', '10')
            attached = True
            run(*tx, 'class', 'add', 'dev', 'tx0', 'parent', '1:', 'classid', '1:10', 'htb',
                'rate', rate, 'ceil', rate, 'quantum', '1514')
            run(*tx, 'qdisc', 'add', 'dev', 'tx0', 'parent', '1:10', 'handle', '10:', 'disco')
        temporary = state.with_suffix('.tmp')
        config = {'mode': mode, 'trace': trace}
        if link_mbps is not None:
            config.update(link_mbps=link_mbps, qdisc_parent='1:10')
        temporary.write_text(json.dumps(config), encoding='utf-8')
        temporary.replace(state)
    except BaseException:
        if attached:
            cleanup(*in_namespace(sender, 'tc', 'qdisc', 'del', 'dev', 'tx0', 'root'))
        cleanup('rmmod', 'sch_disco')
        raise
    print(f'{mode} ready on {sender}/tx0.', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True, type=Path)
    parser.add_argument('--mode', required=True, choices=('fq', 'disco'))
    parser.add_argument('--link-mbps', type=int, help='rate limit shared by DISCO and cross traffic')
    parser.add_argument('--no-trace', action='store_true', help='disable per-packet DISCO logging')
    args = parser.parse_args()
    if sys.platform != 'linux' or os.geteuid() != 0:
        parser.exit(1, 'Run this from the Ubuntu VM with sudo.\n')
    try:
        configure(args.run.resolve(), args.mode, args.link_mbps, args.no_trace)
    except (ValueError, OSError, KeyError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
