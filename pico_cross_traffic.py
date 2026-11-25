"""PSSS TCP workload for the sink-15 -> router-2 -> sink-1 data path."""
from contextlib import ExitStack
import csv
import ipaddress
import json
from pathlib import Path
import select
import subprocess
import sys
import time

from cross_traffic import PORTS, parse_tcp_counters, simulator_config, stop_group, wait_ready
from pico_disco_worker import acknowledgement, command, emit, experiment_routes


def simulator_files(folder):
    names = ('Makefile', 'client.c', 'client.h', 'server.c', 'server.h',
             'common.c', 'common.h', 'ranvar.cpp', 'ranvar.h')
    files = [folder/'src'/name for name in names] + [folder/'flow_size_dist.txt']
    for path in files:
        if not path.is_file():
            raise FileNotFoundError(path)
    return files


def launch(stack, *args):
    proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=sys.stderr,
                            stderr=subprocess.STDOUT, start_new_session=True)
    stack.callback(stop_group, proc)
    return proc


def serve(cfg):
    role = cfg['role']
    branches = cfg['branches']
    server_ip = str(ipaddress.IPv4Address(branches['sink-15']['sink_ip']))
    client_ip = branches['sink-1']['sink_ip']
    if role == 'router-2':
        def interface(branch):
            address = branches[branch]['router_ip']
            return json.loads(command('ip', '-j', '-4', 'addr', 'show', 'to', address+'/32'))[0]['ifname']
        ingress, egress = interface('sink-15'), interface('sink-1')
        route = json.loads(command('ip', '-j', 'route', 'get', client_ip, 'from', server_ip, 'iif', ingress))[0]
        if ingress == egress or route['dev'] != egress or Path('/proc/sys/net/ipv4/ip_forward').read_text().strip() != '1':
            raise RuntimeError('Unexpected router-2 forwarding path')
        emit('route', ingress=ingress, egress=egress, route=route)
        return
    is_server = role == 'sink-15'
    local, peer = (server_ip, client_ip) if is_server else (client_ip, server_ip)
    with ExitStack() as stack:
        dev = experiment_routes(stack, local, branches[role]['router_ip'], [peer])
        route = json.loads(command('ip', '-j', 'route', 'get', peer))[0]
        if (route['dev'], route.get('gateway'), route.get('prefsrc')) != (dev, branches[role]['router_ip'], local):
            raise RuntimeError(f'Unexpected simulator route: {route}')
        if is_server:
            # Bind the staged simulator to its experiment VLAN.
            path = Path('server.c')
            original = path.read_text()
            if original.count('htonl(INADDR_ANY)') != 1:
                raise ValueError('Unrecognized simulator server bind')
            path.write_text(original.replace('htonl(INADDR_ANY)', f'inet_addr("{server_ip}")'))
        target = 'server' if is_server else 'client'
        subprocess.run(['make', target], check=True, timeout=120, stdout=sys.stderr)
        if is_server:
            processes = [launch(stack, './server', '-p', str(port)) for port in PORTS]
            expected = {f'{local}:{port}' for port in PORTS}
            def listening():
                return expected <= {line.split()[-2] for line in command('ss', '-Hlnt').splitlines()}
            wait_ready(listening, processes, 'PSSS listeners')
            emit('listening', route=route)
            acknowledgement('finish', 1800)
        else:
            rows = [line.partition('#')[0].strip() for line in Path('flow_size_dist.txt').read_text().splitlines()]
            Path('cross-cdf.txt').write_text('\n'.join(filter(None, rows))+'\n')
            Path('cross.cfg').write_text(simulator_config(peer, cfg['cross_mbps']))
            emit('ready', route=route)
            acknowledgement('go', 600)
            client = launch(stack, './client', '-c', 'cross.cfg', '-l', 'cross', '-s', str(cfg['cross_seed']))
            def counters():
                return parse_tcp_counters(command('ss', '-Htin', 'state', 'established', 'dst', peer), local, peer)
            deadline = time.monotonic() + 60
            while True:
                current = counters()
                if {int(key[1].rsplit(':', 1)[1]) for key in current} == set(PORTS) and sum(current.values()):
                    break
                if client.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError('PSSS workload did not establish traffic to all ten server ports')
                time.sleep(.1)
            samples = [[time.monotonic_ns(), sum(current.values())]]
            emit('loaded')
            while True:
                finish = select.select([sys.stdin], [], [], .25)[0]
                following = counters()
                if (client.poll() is not None or following.keys() != current.keys()
                        or any(following[k] < v for k, v in current.items())):
                    raise RuntimeError('PSSS TCP streams changed during measurement')
                samples.append([time.monotonic_ns(), sum(following.values())])
                current = following
                if finish:
                    acknowledgement('finish', 5)
                    break
    if is_server:
        emit('stopped')
    else:
        emit('stopped', samples=samples)


def score_load(out, samples):
    scored_coflow = None
    if (out/'warmup-manifest.csv').exists():
        with (out/'manifest.csv').open() as stream:
            scored_coflow = next(csv.DictReader(stream))['coflow_id']
    with (out/'client0.csv').open() as stream:
        arrivals = [(int(row['rx_mono_low_ns']), int(row['rx_mono_high_ns']))
                    for row in csv.DictReader(stream) if row['rx_mono_low_ns'] and row['rx_mono_high_ns']
                    and (scored_coflow is None or row['coflow_id']==scored_coflow)]
    if not arrivals:
        raise ValueError('Missing sink-1 capture clock intervals for cross-traffic scoring')
    first, last = min(a for a,b in arrivals), max(b for a,b in arrivals)
    if samples[0][0] > first or samples[-1][0] < last:
        raise ValueError('TCP samples do not bracket sink-1 arrivals')
    total = elapsed = windows = active = 0
    with (out/'cross-traffic.csv').open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(('start_sink1_mono_ns','end_sink1_mono_ns','tcp_stream_bytes','mbps','inside_arrival_span'))
        for (start, a), (end, b) in zip(samples, samples[1:]):
            inside = first <= start < end <= last
            duration, delta = end-start, b-a
            if duration <= 0 or delta < 0:
                raise ValueError('Invalid TCP counter samples')
            writer.writerow((start, end, delta, delta*8000/duration, int(inside)))
            if inside:
                windows += 1
                active += delta > 0
                elapsed += duration
                total += delta
    if not total:
        raise ValueError('No measured TCP bytes in full sample windows during sink-1 arrivals')
    return dict(stream_bytes=total, measured_seconds=elapsed/1e9, achieved_mbps=total*8000/elapsed,
                windows=windows, windows_with_bytes=active)
