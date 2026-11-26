"""Two-receiver comparison of forward-delay plans and ping-based holds."""
from contextlib import ExitStack, contextmanager
import json
import shlex
import secrets
from statistics import median
import subprocess
from types import SimpleNamespace

from analyze_paired_recovery import read_csv, write_csv
from experiments.layout import source_file
from run_pico_disco import (PICO, ROOT, arrival_interval, load_inventory, read, receive_file,
                            run_arm, save, send, start, start_receivers)
from pico_access_metrics import score_access
from run_pico_reference import delayed_path
from run_pico_scale import campaign_connections, source_hashes
from run_stub import running_stub, ssh


ROLES = ('sink-1', 'sink-16')
METHODS = ('D', 'saglu-app-ping')
RETURN_PATH = """
set -eu
dev=$(ip -o -4 addr show to "$1/32" | awk '{print $2}' | cut -d@ -f1)
test -n "$dev"
route_dev() { ip -o -4 route get "$1" | awk '{for(i=1;i<NF;i++) if($i=="dev") print $(i+1)}'; }
test "$(route_dev "$2")" = "$dev"
test "$(route_dev "${SSH_CONNECTION%% *}")" != "$dev"
root_queue() { tc qdisc show dev "$dev" | awk '/ root /'; }
original=$(root_queue)
case "$original" in "qdisc noqueue 0: root"*) ;; *) exit 1 ;; esac
sudo -n tc qdisc add dev "$dev" root handle 7d00: prio bands 3 priomap 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2
restore() {
  case "$(root_queue)" in "qdisc prio 7d00: root"*) ;; *) exit 1 ;; esac
  sudo -n tc qdisc del dev "$dev" root handle 7d00:
  test "$(root_queue)" = "$original" || exit 1
}
trap restore EXIT
trap 'exit 1' HUP INT TERM
add_path() {
  sudo -n tc qdisc add dev "$dev" parent "7d00:$1" handle "7d0$1:" netem delay "${3}ms"
  sudo -n tc filter add dev "$dev" parent 7d00: protocol ip pref "$1" u32 match ip src "$2/32" match ip dst "$4/32" flowid "7d00:$1"
}
add_path 1 "$3" "$4" "$2"
add_path 2 "$5" "$6" "$2"
echo ready
read -r finish || :
tc -s qdisc show dev "$dev"
"""


@contextmanager
def return_paths(inv, args, delays, out):
    params = [args.gateway, args.source]
    for role, delay in zip(ROLES, delays):
        params.extend([inv['paths'][role]['sink_ip'], str(delay)])
    cmd = shlex.join(['sh','-c',RETURN_PATH,'sh',*params])
    with subprocess.Popen(ssh(inv['nodes'],inv['user'],'router-2',cmd),
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as proc:
        try:
            if proc.stdout.readline().strip() != 'ready':
                raise RuntimeError('Failed to configure the return paths')
            yield
        finally:
            proc.stdin.close()
            out.write_text(proc.stdout.read())
            if proc.wait():
                raise RuntimeError('Router did not verify return-path restoration')


def run_player_arm(args, inv, out, n, seed, *, control=None, begin_tcp=None, ping_divisor=1,replay=None):
    out.mkdir()
    roles = list(inv['paths'])
    cfg = dict(roles=roles, branches=inv['paths'], nodes=inv['nodes'], user=inv['user'],
               source=args.source, gateway=args.gateway, static_updates=n, seed=seed,
               session=secrets.token_hex(16), observe_all=True, access_capture=True, controls={},
               ping_divisor=ping_divisor)
    if control is not None:
        cfg['suite_control'] = control
    cmd = ('set -- $SSH_CONNECTION; exec /usr/bin/python3 -u -c ' +
           shlex.quote((PICO/'stub.py').read_text()) + ' "$3" ""')
    with ExitStack() as stack:
        clients = start_receivers(stack,cfg,roles,out)
        for role in roles:
            settings = dict(session=cfg['session'], sink=cfg['branches'][role]['sink_ip'], mode='clock-only')
            ready = stack.enter_context(running_stub(ssh(cfg['nodes'],cfg['user'],role,cmd),
                                        settings,out/(role+'-scoring-clock.log')))
            if ready['mode'] != 'clock-only':
                raise RuntimeError('Unexpected receiver mode')
            cfg['controls'][role] = ready['control']
        files = [source_file('saglu_sender.py'), source_file('disco_udp.py'), source_file('disco_sendmmsg.py'), PICO/'router.py']
        if control is not None:
            files.append(source_file('pico_path_steps.py'))
        listener = None
        if replay:
            cfg['replay'] = replay
            files += [source_file(f) for f in ('sender_contention.py','disco_batch.py','sch_disco.c',
                                        'disco_calendar.h','disco_beacons.h','Makefile')]
            if replay['rate']:
                listener = start(stack,cfg,roles[-1],'load-sink',[source_file('sender_contention.py')],out)
                cfg['replay']['tcp_port'] = read(listener,'listening')['port']
        proc = start(stack,cfg,'source','replay-source' if replay else 'saglu-source',files,out)
        if begin_tcp:
            read(proc,'warmup_ready')
            begin_tcp()
            send(proc,'traffic_loaded')
        result = read(proc,'done')
        if listener is not None:
            received = read(listener,'done')['received']
            if listener.wait(timeout=15) or received != result['evidence']['tcp_bytes_sent']:
                raise ValueError('Competing stream byte counts differ')
        for client in clients:
            send(client,'finish')
        for name in ('manifest.csv','receipts.csv','warmup-manifest.csv','warmup-receipts.csv'):
            receive_file(proc.stdout,out/name)
        for i,client in enumerate(clients):
            capture = read(client,'capture')
            receive_file(client.stdout,out/f'client{i}.csv')
            save(out/f'client{i}.capture.json',capture['metadata'])
            if client.wait(timeout=15):
                raise RuntimeError('SAGLU receiver cleanup failed')
        if proc.wait(timeout=15) or not result['restored']:
            raise RuntimeError('SAGLU sender cleanup failed')
    if replay:
        save(out/'replay.json',replay)
    else:
        save(out/'player-polls.json',result['polls'])
    save(out/'scoring-clocks.json',result['clocks'])
    (out/'qdisc.txt').write_text(result['qdisc'])
    (out/'filters.txt').write_text(result['filters'])
    events = [dict(clock_before=a,clock_after=b) for a,b in zip(result['clocks'],result['clocks'][1:])]
    bounded = score_access(out,roles,events,arrival_interval,40,
                           first_access=('*','socket'),output=out/'socket-access.csv')
    if not bounded:
        raise RuntimeError('No bounded first socket reads')
    save(out/'run.json',dict(status='complete',qdisc_kind=replay['method'] if replay else 'prio/netem',xdp=False,queues_restored=True,
                             roles=roles,change_source_ns=result.get('evidence',{}),
                             poll_seconds=5,max_ping_ms=600,seed=seed,ping_divisor=ping_divisor))


def score(out, name, rep, condition, updates):
    rows = read_csv(out/'socket-access.csv')
    offers = [r for r in read_csv(out/'manifest.csv') if r['receiver']=='0']
    if len(rows)!=updates or [r['message_id'] for r in offers]!=[r['message_id'] for r in rows]:
        raise ValueError('First-read records must cover every offered update')
    bounded = [(float(r['gap_high_ms']),float(r['completion_high_ms'])) for r in rows if r['status']=='bounded']
    clocks = {role:[] for role in ROLES}
    forward = {role:[] for role in ROLES}
    if name == 'saglu-app-ping':
        polls = json.loads((out/'player-polls.json').read_text())
        for i,role in enumerate(ROLES):
            clocks[role] = [p['path_ms'][i] for p in polls]
    else:
        read_path_evidence(out, clocks, forward)
    rtts = [median(clocks[r]) for r in ROLES]
    expected = (20,60) if condition=='symmetric' else (40,40)
    if any(abs(a-b)>3 for a,b in zip(rtts,expected)) or (condition=='asymmetric' and abs(rtts[0]-rtts[1])>1):
        raise ValueError(f'Observed RTTs do not validate the path setup: {rtts}')
    summary = dict(condition=condition,repeat=rep,method=name,offered=updates,bounded=len(bounded),
                   rtt_A_ms=rtts[0],rtt_B_ms=rtts[1],
                   forward_A_ms=median(forward[ROLES[0]]) if forward[ROLES[0]] else None,
                   forward_B_ms=median(forward[ROLES[1]]) if forward[ROLES[1]] else None,
                   median_gap_upper_ms=median(g for g,t in bounded) if bounded else None)
    for gap in (1,5):
        for deadline in (15,25,40):
            summary[f'sync{gap}_deadline{deadline}'] = sum(g<=gap and t<=deadline for g,t in bounded)
    return summary, [r['app_due_offset_ns'] for r in offers]


def read_path_evidence(out, clocks, forward):
    with (out/'observations.jsonl').open() as f:
        for line in f:
            e = json.loads(line)
            for s in e['samples']:
                if 'reply_router_ns' in s:
                    clocks[s['sink']].append((s['reply_router_ns']-s['tx_router_ns'])/1e6)
            v = e['forecast']
            if v and v.get('delay_ns'):
                for role in ROLES:
                    forward[role].append(v['delay_ns'][role]/1e6)


def campaign(args, options):
    if options.get('case'):
        from saglu_suite import run_case
        return run_case(args, options)
    out = args.output
    out.mkdir(parents=True)
    inv = load_inventory(args.inventory)
    inv = dict(inv,paths={r:inv['paths'][r] for r in ROLES})
    n = options['updates']
    state = dict(**options,status='running',roles=ROLES,forward_ms=[10,30],
                 return_ms=dict(symmetric=[10,30],asymmetric=[30,10]),warmup=100,cross_mbps=0,
                 methods=METHODS)
    save(out/'campaign.json',state)
    save(out/'source-sha256.json',source_hashes())
    rows = []
    try:
        with campaign_connections(inv), ExitStack() as paths:
            for role,delay in zip(ROLES,state['forward_ms']):
                paths.enter_context(delayed_path(inv,role,delay_ms=delay))
            for condition, reverse in state['return_ms'].items():
                with return_paths(inv,args,reverse,out/(condition+'-return-qdisc.txt')):
                    for rep in range(1,options['repeats']+1):
                        trace = None
                        offset = (rep-1)%len(METHODS)
                        for method in METHODS[offset:]+METHODS[:offset]:
                            arm = out/f'{condition}-{rep}-{method}'
                            print(f'{condition} repeat {rep}: {method}, {n} updates',flush=True)
                            settings = dict(vars(args))
                            settings.update(compare_two_probe=True,compare_probe_cadences=True,continuous_probing=True,
                                paired_recovery=True,equal_probe_budget=True,per_path_offsets=True,probe_hz=100,
                                scheduled_probes=True,weighted_recovery=method=='D',early_withdrawal=method=='D',
                                burst_request_bytes=20,rounds_per_burst=2,warmup_updates=100,app_jitter_seed=73000+rep,
                                application_interval_ms=40,step_count=0,cross_traffic_mbps=0,completion_budget_ms=40,
                                observe_all=True,path_condition=condition)
                            if method == 'saglu-app-ping':
                                run_player_arm(args, inv, arm, n, settings['app_jitter_seed'])
                            elif not run_arm(SimpleNamespace(**settings), inv, arm, method, static_updates=n):
                                raise RuntimeError(f'Incomplete arm {arm}')
                            row, schedule = score(arm,method,rep,condition,n)
                            if trace is not None and trace != schedule:
                                raise ValueError('Planned update times differ')
                            trace = schedule
                            rows.append(row)
                            write_csv(out/'comparison.csv',rows)
        state.update(status='complete',queues_restored=True)
    except BaseException as exc:
        state.update(status='failed',error=str(exc))
        raise
    finally:
        save(out/'campaign.json',state)
    from analyze_saglu import analyze
    analyze(out)
    return 0
