"""Replay identical PICO holds through a 100-Mb/s sender bottleneck."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import hashlib
import json
from pathlib import Path
import re
import socket
import struct
import subprocess
import sys
import threading
import time
from types import SimpleNamespace


def recorded_plans(root, repeat, updates, method, rate):
    suite = root/'evaluation'/'saglu-suite-20261126-021403'
    job = json.loads((suite/'jobs.json').read_text())['scale-2']
    path = root/'results'/('live-'+job)/f'rep-{repeat}-D'/'arm'/'manifest.csv'
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    plans = []
    for message in range(1,updates+1):
        copies = sorted((r for r in rows if int(r['message_id'])==message),key=lambda r:int(r['receiver']))
        if ([r['receiver'] for r in copies] != ['0','1'] or
                any(not r['plan_ack_ns'] or r['pico_status']!='ready' for r in copies)):
            raise ValueError('Replay requires two admitted copies per recorded offer')
        plans.append([int(copies[0]['reference_receiver']),[int(r['planned_hold_us']) for r in copies]])
    return dict(method=method,rate=rate,source_job=job,source_manifest_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                plans=plans,txtime_lead_ns=1_000_000,etf_delta_ns=100_000)


def load_sink(cfg):
    from pico_disco_worker import emit
    local = cfg['branches'][cfg['role']]['sink_ip']
    with socket.socket() as listener:
        listener.bind((local,0))
        listener.listen(1)
        listener.settimeout(120)
        emit('listening',port=listener.getsockname()[1])
        conn, peer = listener.accept()
        with conn:
            if peer[0]!=cfg['source']:
                raise ValueError('Unexpected TCP load source')
            conn.settimeout(60)
            total=0
            while data:=conn.recv(262144):
                total+=len(data)
    emit('done',received=total)


def paced_tcp(sock, rate, stop, samples):
    # TCP_INFO bytes_acked is a cumulative Linux u64 at offset 120.
    def sample():
        info = sock.getsockopt(socket.IPPROTO_TCP,socket.TCP_INFO,192)
        samples.append((time.monotonic_ns(),struct.unpack_from('=Q',info,120)[0]))
    payload = bytes(rate*125)  # One millisecond of application payload.
    count = 0
    start = time.monotonic_ns()
    while not stop.is_set():
        if count % 50 == 0:
            sample()
        sock.sendall(payload)
        count+=1
        stop.wait(max(0,(start+count*1_000_000-time.monotonic_ns())/1e9))
    sample()
    sock.shutdown(socket.SHUT_WR)
    return count*len(payload)


def replay_source(cfg):
    from disco_udp import server
    from pico_disco_worker import command, emit, experiment_routes
    from pico_report_transfer import send_file
    from router import calibrate
    spec = cfg['replay']
    disco = spec['method']=='replay-disco'
    clients = [cfg['branches'][r]['sink_ip'] for r in cfg['roles']]
    clocks, samples = [], []
    stop = threading.Event()
    def clock_worker():
        while not stop.is_set():
            clocks.append({r:calibrate(bytes.fromhex(cfg['session']),cfg['controls'][r])[0] for r in cfg['roles']})
            stop.wait(.1)
    evidence = dict(rate_mbps=spec['rate'],capacity_mbps=100,source_manifest_sha256=spec['source_manifest_sha256'])
    with ExitStack() as stack:
        dev = experiment_routes(stack,cfg['source'],cfg['gateway'],clients)
        tc = lambda *args:command('tc',*args)
        orig = tc('qdisc','show','dev',dev)
        if not re.search(r'^qdisc \S+ 0: root',orig,re.M):
            raise RuntimeError('Configured root queue on experiment link')
        if disco:
            if Path('/sys/module/sch_disco').exists():
                raise RuntimeError('sch_disco already loaded')
            subprocess.run(['make'],check=True,stdout=sys.stderr,timeout=120)
            command('insmod','./sch_disco.ko',f"disco_port={cfg['data_port']}",'disco_require_plan=1',
                    'disco_bucket_us=1000','disco_trace=0')
            stack.callback(command,'rmmod','sch_disco')
        tc('qdisc','add','dev',dev,'root','handle','1:','htb','default','10')
        stack.callback(tc,'qdisc','del','dev',dev,'root','handle','1:')
        tc('class','add','dev',dev,'parent','1:','classid','1:10','htb','rate','100mbit','ceil','100mbit','quantum','1514')
        if disco:
            tc('qdisc','add','dev',dev,'parent','1:10','handle','d15c:','disco')
        else:
            tc('qdisc','add','dev',dev,'parent','1:10','handle','2:','prio','bands','2','priomap',*(['1']*16))
            tc('qdisc','add','dev',dev,'parent','2:1','handle','3:','etf','clockid','CLOCK_TAI',
               'delta',str(spec['etf_delta_ns']))
            tc('qdisc','add','dev',dev,'parent','2:2','handle','4:','fq')
            tc('filter','add','dev',dev,'parent','2:','protocol','ip','pref','1','u32','match','ip','protocol','17','0xff',
               'match','ip','dport',str(cfg['data_port']),'0xffff','flowid','2:1')
        dest = clients[-1]
        if spec['rate']:
            sock=stack.enter_context(socket.socket())
            sock.bind((cfg['source'],0)); sock.settimeout(15)
            sock.connect((dest,spec['tcp_port']))
        with ThreadPoolExecutor(max_workers=2) as pool:
            clock=pool.submit(clock_worker)
            load=pool.submit(paced_tcp,sock,spec['rate'],stop,samples) if spec['rate'] else None
            try:
                for prefix,count,seed in [('warmup-',100,cfg['seed']+1_000_000),('',cfg['static_updates'],cfg['seed'])]:
                    args = SimpleNamespace(source=cfg['source'],clients=clients,packets=1,updates=count,mode='disco' if disco else 'etf',
                        qdisc_kind='disco' if disco else 'etf',qdisc_parent='1:10' if disco else '2:1',interface=dev,
                        require_batch_plan=disco,plan_parent=0x10010,access_capture=True,access_headroom_ms=0,
                        feedback_wait_ms=1000,bucket_us=1000,interval_ms=40,app_jitter_seed=seed,
                        data_port=cfg['data_port'],output=prefix+'receipts.csv',manifest=prefix+'manifest.csv',
                        txtime_lead_ns=spec['txtime_lead_ns'])
                    plan_iter=iter([spec['plans'][j%len(spec['plans'])] for j in range(count)])
                    def plan():
                        ref,holds=next(plan_iter)
                        now=time.monotonic_ns()
                        rec=dict(decision_ns=now,pico_session='replay',pico_version='',pico_status='ready',
                                 access_offsets=[None]*len(holds))
                        if disco:
                            rec['valid_until_ns']=now+1_000_000_000
                        return ref,holds,rec
                    server(args,live_plan=plan)
                    with Path(args.manifest).open() as stream:
                        sent=list(csv.DictReader(stream))
                    for i,r in enumerate(sent):
                        msg,idx=divmod(i,len(clients))
                        ref,holds=spec['plans'][msg%len(spec['plans'])]
                        if (int(r['planned_hold_us'])!=holds[idx] or int(r['reference_receiver'])!=ref or
                                disco and not r['plan_ack_ns']):
                            raise ValueError('Replay plan differs from input')
            finally:
                stop.set()
            clock.result()
            evidence['tcp_bytes_sent']=load.result() if load else 0
        with Path('manifest.csv').open() as stream:
            created=[int(r['created_mono_ns']) for r in csv.DictReader(stream) if r['receiver']=='0']
        inside=[(t,b) for t,b in samples if created[0]<=t<=created[-1]]
        evidence['tcp_samples']=inside
        if spec['rate'] and len(inside)<2:
            raise ValueError('No measured overlapping TCP sample windows')
        evidence['achieved_mbps']=(inside[-1][1]-inside[0][1])*8000/(inside[-1][0]-inside[0][0]) if inside else 0
        stats=tc('-s','qdisc','show','dev',dev)
        filters=tc('-s','class','show','dev',dev)
    if tc('qdisc','show','dev',dev)!=orig:
        raise RuntimeError('Sender qdisc restoration failed')
    emit('done',evidence=evidence,qdisc=stats,filters=filters,clocks=clocks,restored=True)
    for name in ('manifest.csv','receipts.csv','warmup-manifest.csv','warmup-receipts.csv'):
        send_file(Path(name),sys.stdout)
