"""Application-ping SAGLU emulation on Linux. No one-way observations enter the player table."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
import json
from pathlib import Path
from statistics import mean
import threading
import time
from types import SimpleNamespace


POLL_NS = 5_000_000_000
MAX_PING_MS = 600


def player_delays(samples, divisor=1):
    # Read ordinary application RTTs. Remove the shaper's own known delay
    # before replacing its absolute setting, or each poll would count it twice.
    pings = [int(mean((ack - sent) / 1e6 for sent, ack, hold in history))
             for history in samples]
    path = [max(0, int(mean((ack - sent) / 1e6 - hold / 1000
                            for sent, ack, hold in history))) for history in samples]
    eligible = [i for i, p in enumerate(pings) if p < MAX_PING_MS]
    target = max((path[i] for i in eligible), default=0)
    if divisor not in (1, 2):
        raise ValueError('Unsupported outbound fraction')
    return pings, path, [(target-p)/divisor if i in eligible else 0 for i,p in enumerate(path)]


def serve(cfg):
    from disco_udp import server
    from pico_disco_worker import command, emit, experiment_routes, suite_measurement, suite_warmup_ready
    from router import calibrate
    roles = cfg['roles']
    clients = [cfg['branches'][r]['sink_ip'] for r in roles]
    histories = [deque(maxlen=16) for r in roles]
    polls = []
    holds = [0] * len(roles)
    next_poll = None
    clocks = []
    stop = threading.Event()

    def sample_clocks():
        token = bytes.fromhex(cfg['session'])
        while True:
            clocks.append({r: calibrate(token, cfg['controls'][r])[0] for r in roles})
            if stop.wait(.1):
                return

    def ack(receiver, sent, seen, hold):
        histories[receiver].append((sent, seen, hold))

    with ExitStack() as stack:
        dev = experiment_routes(stack, cfg['source'], cfg['gateway'], clients)
        tc = lambda *args: command('tc', *args)
        original = tc('qdisc', 'show', 'dev', dev)
        roots = [line.split() for line in original.splitlines() if ' root ' in line + ' ']
        if len(roots) != 1 or roots[0][2] != '0:':
            raise RuntimeError(f'Existing root queue on {dev}: {original}')
        bands = min(16,max(3,len(clients)+1))
        tc('qdisc','add','dev',dev,'root','handle','7a00:','prio','bands',str(bands),'priomap',*([str(bands-1)]*16))
        def restore():
            tc('qdisc','del','dev',dev,'root','handle','7a00:')
            if tc('qdisc','show','dev',dev) != original:
                raise RuntimeError('SAGLU sender queue restoration failed')
        stack.callback(restore)
        parent = '7a00:'
        if len(clients)==16:
            # Separate application packets from incidental traffic using an outer classifier.
            tc('qdisc','add','dev',dev,'parent','7a00:1','handle','7900:','prio','bands','16')
            tc('filter','add','dev',dev,'parent','7a00:','protocol','ip','pref','1','u32',
               'match','ip','protocol','17','0xff','match','ip','dport',str(cfg['data_port']),'0xffff','flowid','7a00:1')
            parent = '7900:'
        for i, ip in enumerate(clients, 1):
            tc('qdisc','add','dev',dev,'parent',f'{parent}{i:x}','handle',f'7a{i:02x}:','netem','delay','0ms')
            tc('filter','add','dev',dev,'parent',parent,'protocol','ip','pref',str(i),
               'u32','match','ip','dst',ip+'/32','match','ip','protocol','17','0xff',
               'match','ip','dport',str(cfg['data_port']),'0xffff','flowid',f'{parent}{i:x}')

        def plan():
            nonlocal next_poll, holds
            now = time.monotonic_ns()
            if all(histories) and (next_poll is None or now >= next_poll):
                pings, path, new = player_delays(histories,cfg.get('ping_divisor',1))
                for i, delay in enumerate(new, 1):
                    if holds[i-1] != delay:
                        tc('qdisc','change','dev',dev,'parent',f'{parent}{i:x}','handle',f'7a{i:02x}:',
                           'netem','delay',f'{delay}ms')
                polls.append(dict(at_ns=now, samples=[list(h) for h in histories],
                                  ping_ms=pings, path_ms=path, holds_ms=new))
                holds = new
                next_poll = (now if next_poll is None else next_poll) + POLL_NS
            return holds.index(min(holds)), [int(h*1000) for h in holds], dict(
                decision_ns=time.monotonic_ns(), pico_session='', pico_version='',
                pico_status='', access_offsets=[None]*len(roles))

        args = SimpleNamespace(clients=clients, source=cfg['source'], interface=dev,
            mode='saglu', qdisc_kind='prio', qdisc_parent=None, packets=1, interval_ms=40,
            access_capture=True, access_headroom_ms=0, feedback_wait_ms=1000,
            data_port=cfg['data_port'], on_ack=ack, sendmmsg=True)
        evidence = {}
        with ThreadPoolExecutor(max_workers=1) as pool:
            clock_task = pool.submit(sample_clocks)
            try:
                suite_warmup_ready(cfg)
                for prefix, count, seed in [('warmup-',100,cfg['seed']+1_000_000),('',cfg['static_updates'],cfg['seed'])]:
                    args.output, args.manifest = prefix+'receipts.csv', prefix+'manifest.csv'
                    args.updates, args.app_jitter_seed = count, seed
                    with nullcontext() if prefix else suite_measurement(cfg,args,evidence):
                        server(args, live_plan=plan)
            finally:
                stop.set()
            clock_task.result()
        stats = tc('-s','qdisc','show','dev',dev)
        filters = tc('-s','filter','show','dev',dev,'parent','7a00:')
    if not polls or len(clocks) < 2:
        raise RuntimeError('Missing player pings or scoring clocks')
    from pico_report_transfer import send_file
    import sys
    emit('done', clocks=clocks, polls=polls, qdisc=stats, filters=filters, restored=True,evidence=evidence)
    for name in ('manifest.csv','receipts.csv','warmup-manifest.csv','warmup-receipts.csv'):
        send_file(Path(name), sys.stdout)
