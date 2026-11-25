"""Run the existing CAIDA TCP simulator across the local sender's egress."""

from contextlib import ExitStack
import csv
import json
import os
import re
import signal
import subprocess
import time
from typing import NamedTuple

from run_local import PROJECT, ROUTER_IP, SENDER_IP, in_namespace, run


DEFAULT_SIMULATOR = PROJECT.parent / 'Schedulers' / 'Simulator' / 'src' / 'simulator'
PORTS = tuple(range(5050, 5060))
TCP_SAMPLE_NS = 100_000_000


class TcpSample(NamedTuple):
    monotonic_ns: int
    realtime_ns: int
    received: dict


def tcp_counters(router):
    start_ns = time.monotonic_ns()
    start_wall_ns = time.time_ns()
    output = run(*in_namespace(router, 'ss', '-Htin', 'state', 'established',
                               'dst', SENDER_IP), capture=True)
    wall_ns = (start_wall_ns + time.time_ns()) // 2
    sample_ns = (start_ns + time.monotonic_ns()) // 2
    return TcpSample(sample_ns, wall_ns, parse_tcp_counters(output, ROUTER_IP, SENDER_IP))


def parse_tcp_counters(output, local_ip, peer_ip):
    connections = {}
    connection = None
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 4 and fields[-2].startswith(f'{local_ip}:'):
            local, peer = fields[-2:]
            if peer.startswith(f'{peer_ip}:') and int(peer.rsplit(':', 1)[1]) in PORTS:
                connection = (local, peer)
                connections[connection] = 0
            else:
                connection = None
        elif connection is not None:
            received = re.search(r'\bbytes_received:(\d+)', line)
            if received:
                connections[connection] = int(received[1])
    return connections


def wait_ready(ready, processes, name):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if any(process.poll() is not None for process in processes):
            break
        if ready():
            return
        time.sleep(0.1)
    raise RuntimeError(f'{name} did not become ready. See cross-*.log.')


def stop_group(process):
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def received_delta(before, after):
    if before.received.keys() != after.received.keys():
        raise RuntimeError('CAIDA TCP connections did not span the sender run. See cross-client.log.')
    deltas = [after.received[socket] - count for socket, count in before.received.items()]
    if any(delta < 0 for delta in deltas):
        raise RuntimeError('A CAIDA TCP receive counter went backwards.')
    return sum(deltas)


def sample_sender(command, router, start):
    samples = [start]
    deadline = start.monotonic_ns + TCP_SAMPLE_NS
    process = subprocess.Popen(command, start_new_session=True)
    try:
        while True:
            timeout = max(0, (deadline - time.monotonic_ns()) / 1e9)
            try:
                status = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                sample = tcp_counters(router)
                received_delta(samples[-1], sample)
                samples.append(sample)
                periods = (sample.monotonic_ns - start.monotonic_ns) // TCP_SAMPLE_NS
                deadline = max(deadline + TCP_SAMPLE_NS,
                               start.monotonic_ns + (periods + 1) * TCP_SAMPLE_NS)
            else:
                if status:
                    raise subprocess.CalledProcessError(status, command)
                return samples, tcp_counters(router)
    finally:
        if process.poll() is None:
            stop_group(process)


def write_windows(output, manifest, samples):
    with manifest.open(encoding='utf-8', newline='') as stream:
        generation_ns = [int(row['generated_ns']) for row in csv.DictReader(stream)]
    first_update, last_update = min(generation_ns), max(generation_ns)
    fields = ('start_realtime_ns', 'end_realtime_ns', 'duration_ns', 'tcp_payload_bytes',
              'tcp_rx_mbps', 'within_update_span', 'timing_valid')
    active_windows = 0
    rejected_timing = 0
    with (output / 'cross_tcp_windows.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        for before, after in zip(samples, samples[1:]):
            elapsed = after.monotonic_ns - before.monotonic_ns
            payload = received_delta(before, after)
            within = first_update <= before.realtime_ns <= after.realtime_ns <= last_update
            # Keep near-periodic windows and reject clock steps and missed samples.
            timing_valid = (80_000_000 <= elapsed <= 120_000_000 and
                            abs(after.realtime_ns - before.realtime_ns - elapsed) <= 1_000_000)
            active_windows += within and timing_valid
            rejected_timing += within and not timing_valid
            writer.writerow(dict(start_realtime_ns=before.realtime_ns,
                                 end_realtime_ns=after.realtime_ns, duration_ns=elapsed,
                                 tcp_payload_bytes=payload, tcp_rx_mbps=payload * 8_000 / elapsed,
                                 within_update_span=int(within), timing_valid=int(timing_valid)))
    return active_windows, rejected_timing


def simulator_config(server_ip, load_mbps):
    servers = '\n'.join(f'server {server_ip} {port}' for port in PORTS)
    return (servers + '\nreq_size_dist cross-cdf.txt\nfanout 10 90\nfanout 1 10\n'
            + f'load {load_mbps}Mbps\nnum_reqs 100000\n')


def run_with_cross_traffic(output, sender, router, command, manifest, simulator,
                           link_mbps, load_mbps, seed):
    binaries = {name: simulator / 'bin' / name for name in ('client', 'server')}
    for path in binaries.values():
        if not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f'Cannot execute {path}. Build the existing simulator in {simulator}.')

    # The simulator's CDF loader treats every line as a numeric row.
    cdf = simulator / 'flow_size_dist.txt'
    rows = [line.partition('#')[0].strip() for line in cdf.read_text(encoding='utf-8').splitlines()]
    (output / 'cross-cdf.txt').write_text('\n'.join(filter(None, rows)) + '\n', encoding='utf-8')
    config = simulator_config(SENDER_IP, load_mbps)
    (output / 'cross.cfg').write_text(config, encoding='utf-8')

    with ExitStack() as stack:
        server_log = stack.enter_context((output / 'cross-server.log').open('w', encoding='utf-8'))
        servers = []
        for port in PORTS:
            server = subprocess.Popen(
                in_namespace(sender, 'stdbuf', '-oL', str(binaries['server']), '-p', str(port)),
                cwd=output, stdout=server_log, stderr=subprocess.STDOUT, start_new_session=True)
            stack.callback(stop_group, server)
            servers.append(server)

        def listeners_ready():
            listeners = run(*in_namespace(sender, 'ss', '-Hlnt'), capture=True)
            listening = {line.split()[-2].rsplit(':', 1)[-1] for line in listeners.splitlines()
                         if line.strip()}
            return all(str(port) in listening for port in PORTS)

        wait_ready(listeners_ready, servers, 'CAIDA TCP listeners')
        client_log = stack.enter_context((output / 'cross-client.log').open('w', encoding='utf-8'))
        client = subprocess.Popen(
            in_namespace(router, 'stdbuf', '-oL', str(binaries['client']), '-c', 'cross.cfg',
                         '-l', 'cross', '-s', str(seed)),
            cwd=output, stdout=client_log, stderr=subprocess.STDOUT, start_new_session=True)
        stack.callback(stop_group, client)
        wait_ready(lambda: len(tcp_counters(router).received) == len(PORTS), [client],
                   'CAIDA TCP client connections')
        time.sleep(2)
        start = tcp_counters(router)
        if (client.poll() is not None or len(start.received) != len(PORTS)
                or not sum(start.received.values())):
            raise RuntimeError('CAIDA TCP traffic was absent after warm-up. See cross-client.log.')

        samples, end = sample_sender(command, router, start)
        if client.poll() is not None:
            raise RuntimeError('CAIDA TCP connections did not span the sender run. See cross-client.log.')
        received_bytes = received_delta(start, end)
        if received_bytes <= 0:
            raise RuntimeError('No CAIDA TCP payload was received during the sender run.')

    active_windows, rejected_timing = write_windows(output, manifest, samples)
    seconds = (end.monotonic_ns - start.monotonic_ns) / 1e9
    summary = dict(simulator=str(simulator), workload='caida_tcp', seed=seed,
                   load_mbps=load_mbps, link_mbps=link_mbps, connections=len(start.received),
                   tcp_payload_received_bytes=received_bytes, sender_window_seconds=seconds,
                   tcp_rx_mbps=received_bytes * 8 / seconds / 1e6,
                   tcp_sample_period_ms=TCP_SAMPLE_NS // 1_000_000,
                   active_tcp_windows=active_windows, rejected_active_tcp_windows=rejected_timing)
    (output / 'cross_traffic.json').write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
    print(f'CAIDA TCP received {summary["tcp_rx_mbps"]:.2f} Mbps during the sender window.', flush=True)
