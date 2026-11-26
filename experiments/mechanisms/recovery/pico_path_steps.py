"""Apply and timestamp repeated path changes independently of the PICO estimator."""
import json
import os
import select
import socket
import struct
import sys
import time


REQUEST = struct.Struct('!16sI')


def run_schedule(cfg, stop):
    markers = []
    start = time.monotonic()
    token = bytes.fromhex(cfg['session'])
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((cfg['source'], 0))
        sock.connect(tuple(cfg['step_peer']))
        sock.settimeout(.5)
        for seq in range(1, cfg['step_count'] + 1):
            if stop.wait(max(0, start + cfg.get('step_interval_s', 5) * seq - time.monotonic())):
                raise RuntimeError('Traffic stopped before the final scheduled change')
            packet = REQUEST.pack(token, seq)
            lo = time.monotonic_ns()
            failure = None
            for attempt in range(4):
                try:
                    sock.send(packet)
                    if sock.recv(128) == packet:
                        break
                except (socket.timeout, ConnectionRefusedError) as exc:
                    failure = exc
                    if isinstance(exc, ConnectionRefusedError) and attempt < 3:
                        stop.wait(.25)
            else:
                raise RuntimeError(f"Router {cfg['step_peer']} did not acknowledge path change "
                                   f"{seq}/{cfg['step_count']} after four requests") from failure
            marker = dict(step=seq,before_ns=lo,after_ns=time.monotonic_ns())
            if 'suite_phases' in cfg:
                marker['configured_delays_ms'] = cfg['suite_phases'][seq]
            else:
                marker.update(sink1_ms=cfg.get('step_delay_ms',20) if seq%2 else 0,
                              expected_reference='sink-1' if seq%2 else 'sink-16')
            markers.append(marker)
    return markers


def serve(cfg):
    from pico_disco_worker import command, emit
    path = cfg['branches']['sink-1']
    dev, = json.loads(command('ip', '-j', '-4', 'addr', 'show', 'to', path['router_ip'] + '/32'))
    dev = dev['ifname']
    def route(*args):
        return json.loads(command('ip', '-j', 'route', 'get', *args))[0]['dev']
    if route(path['sink_ip'], 'from', path['router_ip']) != dev or route(os.environ['SSH_CONNECTION'].split()[0]) == dev:
        raise RuntimeError('Expected a dedicated sink-1 experiment interface')
    def root():
        return command('tc', 'qdisc', 'show', 'dev', dev)
    original = root()
    if not original.startswith('qdisc noqueue 0: root') or '\n' in original:
        raise RuntimeError(f'Expected a default queue on {dev}, found {original}')
    token = bytes.fromhex(cfg['session'])
    last = 0
    applied = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((cfg['gateway'], 0))
        command('tc', 'qdisc', 'add', 'dev', dev, 'root', 'handle', '7e01:', 'netem', 'delay', '0ms')
        try:
            print(f"Step listener {sock.getsockname()} on {dev}; session {cfg['session']}", file=sys.stderr, flush=True)
            emit('ready', step_peer=sock.getsockname())
            while True:
                ready, _, _ = select.select([sys.stdin, sock], [], [], 1800)
                if sys.stdin in ready:
                    if sys.stdin.readline().strip() != 'restore' or last != cfg['step_count']:
                        raise RuntimeError(f'Router interrupted after {last} changes')
                    break
                if not ready:
                    raise TimeoutError('Router timed out waiting for source or controller')
                packet, peer = sock.recvfrom(128)
                if peer[0] != cfg['source'] or len(packet) != REQUEST.size:
                    continue
                session, seq = REQUEST.unpack(packet)
                if session != token or not 1 <= seq <= cfg['step_count']:
                    continue
                if seq == last + 1:
                    delay = f"{cfg.get('step_delay_ms', 20)}ms" if seq % 2 else '0ms'
                    before = time.monotonic_ns()
                    command('tc', 'qdisc', 'change', 'dev', dev, 'root', 'handle', '7e01:', 'netem', 'delay', delay)
                    after = time.monotonic_ns()
                    applied.append(dict(step=seq, delay=delay, start_router_ns=before,
                                        end_router_ns=after, qdisc=root()))
                    last = seq
                    print(f'Applied step {seq} on {dev}: {delay}', file=sys.stderr, flush=True)
                if seq == last:
                    sock.sendto(packet, peer)
        finally:
            if not root().startswith('qdisc netem 7e01: root'):
                raise RuntimeError(f'Unexpected queue on {dev} during cleanup')
            command('tc', 'qdisc', 'del', 'dev', dev, 'root', 'handle', '7e01:')
            if root() != original:
                raise RuntimeError(f'Failed to restore {dev}')
    emit('restored', changes=last, applied=applied, interface=dev)
