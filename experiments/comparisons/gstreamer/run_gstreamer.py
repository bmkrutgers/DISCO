"""Run stock GStreamer RTP components on the DISCO allocation."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import json
import secrets
import shlex
import subprocess
from statistics import median
from types import SimpleNamespace

from analyze_paired_recovery import read_csv, write_csv
from pico_access_metrics import score_access
from pico_cross_traffic import simulator_files
from pico_report_transfer import receive_file
from experiments.layout import source_file
from run_pico_disco import ROOT, PICO, arrival_interval, load_inventory, read, run_arm, save, send, start
from run_pico_reference import delayed_path
from run_pico_scale import campaign_connections, source_hashes
from run_stub import ssh


INSPECT = """
import gi, json
for name in ('Gst','GstNet'):
    gi.require_version(name,'1.0')
from gi.repository import Gst, GstNet
Gst.init(None)
elements = ['appsrc','rtpgstpay','multiudpsink','udpsrc','rtpjitterbuffer','rtpgstdepay','fakesink']
for name in elements:
    if Gst.ElementFactory.make(name) is None:
        raise RuntimeError('Missing GStreamer element ' + name)
j = Gst.ElementFactory.make('rtpjitterbuffer')
assert j.find_property('rfc7273-sync')
print(json.dumps(dict(version=Gst.version_string(), default_latency_ms=j.get_property('latency'))))
"""


def preflight(inv, roles, install):
    def check(role):
        def remote(cmd, timeout):
            return subprocess.run(ssh(inv['nodes'],inv['user'],role,cmd), capture_output=True,
                                  text=True, timeout=timeout)
        inspect = '/usr/bin/python3 -c ' + shlex.quote(INSPECT)
        r = remote(inspect, 25)
        if r.returncode and install:
            packages = ('python3-gi python3-gst-1.0 gir1.2-gst-plugins-base-1.0 '
                        'gstreamer1.0-plugins-base gstreamer1.0-plugins-good')
            cmd = ('sudo -n timeout 100 apt-get -o Acquire::Retries=1 -o Acquire::http::Timeout=12 update && '
                   'sudo -n env DEBIAN_FRONTEND=noninteractive apt-get -y --no-install-recommends '
                   '-o DPkg::Lock::Timeout=45 -o Acquire::Retries=1 install ' + packages)
            r = remote(cmd, 180)
            if not r.returncode:
                r = remote(inspect, 25)
        if r.returncode:
            raise RuntimeError(f'{role}: {r.stderr[-1500:]} {r.stdout[-500:]}')
        result = json.loads(r.stdout)
        if role == 'source':
            peers = remote('ntpq -pn', 15)
            result['ntp_host'] = next(line.split()[0][1:] for line in peers.stdout.splitlines()
                                      if line.startswith('*'))
        return role,result
    with ThreadPoolExecutor(max_workers=6) as pool:
        return dict(pool.map(check,['source',*roles]))


def campaign(args, options):
    inv = load_inventory(args.inventory)
    roles = ['sink-1','sink-16'] if options['smoke'] else [f'sink-{n}' for n in range(1,17)]
    folder = args.output
    folder.mkdir(parents=True)
    state = dict(status='running', roles=roles, **options)
    save(folder/'campaign.json', state)
    save(folder/'source-sha256.json', source_hashes())
    try:
        with campaign_connections(inv):
            state['preflight'] = preflight(inv, roles, options['install'])
            if not options['preflight_only']:
                run_trials(folder, args, inv, state)
        state['status'] = 'complete'
    except BaseException as exc:
        state.update(status='failed',error=str(exc))
        raise
    finally:
        save(folder/'campaign.json', state)
    return 0


def callback_span_load(out, scored):
    # Both sets of TCP counters and client0 callbacks use sink-1's monotonic clock.
    if (out/'tcp-samples.json').is_file():
        samples = json.loads((out/'tcp-samples.json').read_text())['samples']
        windows = [(a, b, y-x) for (a,x),(b,y) in zip(samples, samples[1:])]
    elif (out/'cross-traffic.csv').is_file():
        windows = [(int(r['start_sink1_mono_ns']), int(r['end_sink1_mono_ns']), int(r['tcp_stream_bytes']))
                   for r in read_csv(out/'cross-traffic.csv')]
    else:
        return None
    callbacks = [int(r['app_access_mono_ns']) for r in read_csv(out/'client0.csv')
                 if (r['coflow_id'],r['message_id']) in scored]
    if not callbacks:
        return None
    first, last = min(callbacks), max(callbacks)
    inside = [(end-start,size) for start,end,size in windows if first <= start < end <= last]
    if not inside:
        return None
    return round(8000 * sum(size for duration,size in inside) / sum(duration for duration,size in inside), 3)


def summarize(out, receiver_count):
    data = read_csv(out/'application-access.csv')
    bounds = [(float(r['gap_high_ms']),float(r['completion_high_ms'])) for r in data if r['status']=='bounded']
    return dict(offered=len(data), delivered_all=sum(int(r['receivers'])==receiver_count for r in data),
                bounded=len(bounds), sync1=sum(g<=1 for g,t in bounds),
                sync2=sum(g<=2 for g,t in bounds), sync5=sum(g<=5 for g,t in bounds),
                deadline40=sum(t<=40 for g,t in bounds), joint1=sum(g<=1 and t<=40 for g,t in bounds),
                joint2=sum(g<=2 and t<=40 for g,t in bounds), joint5=sum(g<=5 and t<=40 for g,t in bounds),
                achieved_tcp_mbps=callback_span_load(out,{(r['coflow_id'],r['message_id']) for r in data}))


def gst_arm(out, cfg, simulator):
    out.mkdir()
    roles = cfg['roles']
    files = [source_file('gstreamer_rtp.py'),PICO/'router.py',source_file('pico_path_steps.py'),source_file('disco_udp.py')]
    with ExitStack() as stack:
        def worker(role,kind,extra):
            return start(stack,cfg,role,kind,extra,out)
        def launch_sink(role, owner):
            proc = start(owner,cfg,role,'gst-sink',files,out)
            return proc, read(proc,'listening')
        owners = [stack.enter_context(ExitStack()) for role in roles]
        with ThreadPoolExecutor(max_workers=8) as pool:
            launched = list(pool.map(launch_sink,roles,owners))
        sinks = [proc for proc,info in launched]
        endpoints = {role:info for role,(_,info) in zip(roles,launched)}
        cfg['endpoints'] = endpoints
        if cfg['step_count']:
            router = worker('router-2','steps',[source_file('pico_path_steps.py')])
            cfg['step_peer'] = read(router,'ready')['step_peer']
        if cfg['cross_mbps']:
            helpers = [source_file(n) for n in ('pico_cross_traffic.py','cross_traffic.py','run_local.py')]
            check = worker('router-2','cross',helpers)
            route = read(check,'route')
            if check.wait(timeout=15):
                raise RuntimeError('Cross-traffic route verification failed')
            payload = helpers+simulator_files(simulator)
            server = worker('sink-15','cross',payload)
            read(server,'listening')
            client = worker('sink-1','cross',payload)
            read(client,'ready')
        src = worker('source','gst-source',files)
        read(src,'ready')
        if cfg['cross_mbps']:
            send(client,'go')
            read(client,'loaded')
        send(src,'go')
        report = read(src,'data')
        receive_file(src.stdout,out/'manifest.csv')
        if src.wait(timeout=15):
            raise RuntimeError('Sender cleanup failed')
        for proc in sinks:
            send(proc,'finish')
        if cfg['cross_mbps']:
            send(client,'finish')
            samples = read(client,'stopped')['samples']
            send(server,'finish')
            read(server,'stopped')
            if client.wait(timeout=15) or server.wait(timeout=15):
                raise RuntimeError('Cross traffic did not stop')
            save(out/'tcp-samples.json',dict(seed=cfg['cross_seed'],samples=samples,route=route))
        for i,proc in enumerate(sinks):
            read(proc,'capture')
            receive_file(proc.stdout,out/f'client{i}.csv')
            if proc.wait(timeout=15):
                raise RuntimeError('Receiver cleanup failed')
        if cfg['step_count']:
            send(router,'restore')
            restored = read(router,'restored')
            if router.wait(timeout=15) or restored['changes'] != cfg['step_count']:
                raise RuntimeError('Router failed to complete or restore all path changes')
            save(out/'router-steps.json',restored)
    save(out/'path-changes.json',report['steps'])
    clocks = report['clocks']
    save(out/'clock-observations.json',clocks)
    # score_access expects consecutive observation pairs. Keep missing exchanges in place.
    events = [dict(clock_before=a,clock_after=b) for a,b in zip(clocks[::2],clocks[1::2])]
    if len(clocks)%2:
        events.append(dict(clock_before=clocks[-1],clock_after={r:None for r in roles}))
    score_access(out,roles,events,arrival_interval,40)
    summary = summarize(out, len(roles))
    timing = {}
    for i,r in enumerate(roles):
        rows = read_csv(out/f'client{i}.csv')
        errors = [abs(int(v['playout_pts_reference_ns'])-int(v['source_reference_ns']))/1e6 for v in rows]
        measured = sum(int(v['message_id']) <= cfg['static_updates'] for v in rows)
        timing[r] = dict(callbacks=measured,warmup_callbacks=len(rows)-measured,
                         median_pts_error_ms=median(errors) if errors else None,
                         max_pts_error_ms=max(errors,default=None))
    save(out/'run.json',dict(**cfg, measured=summary,reference_clock_check=timing))
    if any(t['median_pts_error_ms'] is None or t['median_pts_error_ms']>2 for t in timing.values()):
        raise RuntimeError(f'Cannot verify shared-clock RTP playout on every sink: {timing}')
    if any(sum(bool(sample[r]) for sample in clocks)<2 for r in roles):
        raise RuntimeError('Missing independent clock observations for callback scoring')
    return summary


def run_trials(folder,args,inv,state):
    smoke = state['smoke']
    def steps(count):
        return max(0,(count*40-2000)//5000)
    total = min(100,state['updates']) if smoke else state['updates']
    if not smoke and not steps(total):
        raise ValueError('Allow at least one five-second change and two seconds of traffic')
    common = dict(nodes=inv['nodes'],user=inv['user'],branches=inv['paths'],roles=state['roles'],
                  source=args.source,gateway=args.gateway,ntp_host=state['preflight']['source']['ntp_host'],
                  step_interval_s=5,step_delay_ms=35,cross_mbps=0 if smoke else 100)
    def run_gst(name,n,rep,latency,calibration=False):
        cfg = dict(common,session=secrets.token_hex(16),coflow=secrets.randbits(32),
                   static_updates=n,latency_ms=latency,warmup=100 if smoke or calibration else 1000,
                   step_count=0 if smoke else steps(n),cross_seed=9041 if calibration else 41+rep,
                   app_seed=573001 if calibration else 73000+rep)
        print(f'{name}: {n} updates, latency={latency}, seed={cfg["app_seed"]}',flush=True)
        return gst_arm(folder/name,cfg,args.simulator)
    with delayed_path(inv,'sink-16',delay_ms=25,on_restored=lambda:state.update(router_restored=True)):
        if smoke:
            for name,latency in [('default',None),('short-buffer',20)]:
                run_gst(name,total,1,latency)
            return
        trials = []
        for ms in range(0,41,5):
            trials.append(dict(latency_ms=ms, **run_gst(f'calibration-{ms}',400,0,ms,True)))
        # The selection uses only a separate calibration trace. Ties favor the smaller buffer.
        selected = max(trials,key=lambda r:(r['joint5'],r['joint2'],-r['latency_ms']))['latency_ms']
        save(folder/'calibration.json',dict(candidates=trials,selected_ms=selected))
        rows = []
        for rep in range(1,state['repeats']+1):
            order = ['D','gst-default','gst-calibrated']
            offset = (rep-1)%3
            schedules = []
            for arm in order[offset:]+order[:offset]:
                name = f'rep-{rep:02d}-{arm}'
                if arm == 'D':
                    opts = SimpleNamespace(**vars(args))
                    for k,v in dict(compare_two_probe=True,compare_probe_cadences=True,continuous_probing=True,
                                    paired_recovery=True,equal_probe_budget=True,per_path_offsets=True,probe_hz=100,
                                    weighted_recovery=True,scheduled_probes=True,burst_request_bytes=20,
                                    rounds_per_burst=2,early_withdrawal=True,warmup_updates=1000,app_jitter_seed=73000+rep,
                                    path_skew_ms=25,application_interval_ms=40,step_interval_s=5,step_count=steps(total),
                                    cross_traffic_mbps=100,cross_seed=41+rep,completion_budget_ms=40).items():
                        setattr(opts,k,v)
                    if not run_arm(opts,inv,folder/name,'D',static_updates=total):
                        raise RuntimeError(f'Incomplete DISCO repeat {rep}')
                    summary = summarize(folder/name,len(state['roles']))
                else:
                    summary = run_gst(name,total,rep,None if arm=='gst-default' else selected)
                with (folder/name/'manifest.csv').open() as f:
                    schedules.append([int(v['app_due_offset_ns']) for v in csv.DictReader(f) if v['receiver']=='0'])
                if len(schedules[-1])!=total or schedules[-1]!=schedules[0]:
                    raise RuntimeError('Application offer traces differ')
                rows.append(dict(repeat=rep,arm=arm,**summary))
            write_csv(folder/'comparison.csv',rows)
