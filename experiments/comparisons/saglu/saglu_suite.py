"""Run a matched case on one allocation, verifying each arm before scoring."""
from contextlib import ExitStack, contextmanager
import json
import secrets
from types import SimpleNamespace

from analyze_saglu import audit_players, read_rows
from experiments.layout import source_file
from run_saglu import METHODS, ROOT, campaign_connections, load_inventory, read, run_arm, run_player_arm, save, send, source_hashes, start
from saglu_matrix import CASES, REVIEW_CASES


@contextmanager
def traffic(stack,args,cfg,case,folder,seed):
    if not case['cross']:
        yield None
        return
    from pico_cross_traffic import simulator_files,score_load
    files = [source_file(name) for name in ('pico_cross_traffic.py','cross_traffic.py','run_local.py')]
    config = dict(cfg,cross_mbps=case['cross'],cross_seed=seed)
    checker = start(stack,config,'router-2','cross',files,folder)
    route = read(checker,'route')
    if checker.wait(timeout=15):
        raise ValueError('TCP path verification failed')
    files += simulator_files(args.simulator)
    server = start(stack,config,'sink-15','cross',files,folder)
    read(server,'listening')
    consumer = start(stack,config,'sink-1','cross',files,folder)
    read(consumer,'ready')
    def begin():
        send(consumer,'go')
        read(consumer,'loaded')
    yield begin
    send(consumer,'finish')
    samples = read(consumer,'stopped')['samples']
    send(server,'finish')
    read(server,'stopped')
    if consumer.wait(timeout=15) or server.wait(timeout=15):
        raise ValueError('TCP workload shutdown failed')
    summary = score_load(folder/'arm',samples)
    save(folder/'tcp.json',dict(**summary,route=route,offered_mbps=case['cross']))


def run_case(args,opts):
    name = opts['case']
    case = REVIEW_CASES[name] if name in REVIEW_CASES else CASES[name]
    n = len(case['phases'][0][0])
    roles = [f'sink-{i}' for i in range(1,n)] + ['sink-16']
    inv = load_inventory(args.inventory)
    group = dict(inv,paths={r:inv['paths'][r] for r in roles})
    out = args.output
    out.mkdir()
    state = dict(**opts,condition=case,roles=roles,status='running',completed=[])
    save(out/'campaign.json',state)
    save(out/'source-sha256.json',source_hashes())
    try:
        with campaign_connections(inv):
            for rep in range(1,opts['repeats']+1):
                seed = 73000+rep
                schedule = None
                methods = ('D', 'D-trace-off') if case.get('cpu_pair') else METHODS
                if 'sender_load_mbps' in case:
                    methods = ('replay-disco','replay-etf')
                for method in methods if rep%2 else reversed(methods):
                    folder = out/f'rep-{rep}-{method}'
                    folder.mkdir()
                    print(f"{name}, repeat {rep}, {method}, {n} receivers",flush=True)
                    arm = folder/'arm'
                    cfg = dict(session=secrets.token_hex(16),roles=roles,case=case,nodes=inv['nodes'],
                               branches=inv['paths'],user=inv['user'],static_updates=opts['updates'],
                               source=args.source,gateway=args.gateway)
                    with ExitStack() as stack:
                        router = start(stack,cfg,'router-2','suite-router',[source_file('saglu_paths.py'),source_file('pico_path_steps.py')],folder)
                        peer = read(router,'ready')['peer']
                        control = dict(step_peer=peer,session=cfg['session'],source=args.source,
                                       step_count=len(case['phases'])-1,step_interval_s=case['interval'],
                                       suite_phases=case['phases'],tcp_at_warmup=bool(case['cross']))
                        with traffic(stack,args,cfg,case,folder,seed) as begin_tcp:
                            if method in ('D','D-trace-off'):
                                settings = dict(vars(args))
                                control['cpu_trace_off'] = method == 'D-trace-off'
                                control['cpu_pair'] = bool(case.get('cpu_pair'))
                                settings.update(compare_two_probe=True,compare_probe_cadences=True,
                                    continuous_probing=True,paired_recovery=True,equal_probe_budget=True,
                                    per_path_offsets=True,probe_hz=100,scheduled_probes=True,weighted_recovery=True,
                                    early_withdrawal=True,burst_request_bytes=20,rounds_per_burst=2,
                                    warmup_updates=100,app_jitter_seed=seed,application_interval_ms=40,
                                    step_count=0,cross_traffic_mbps=0,completion_budget_ms=40,observe_all=True,
                                    path_condition=name,suite_control=control,suite_begin_tcp=begin_tcp)
                                if not run_arm(SimpleNamespace(**settings),group,arm,method,static_updates=opts['updates']):
                                    raise ValueError(f'Incomplete DISCO trace in {arm}')
                            elif method.startswith('replay-'):
                                from sender_contention import recorded_plans
                                replay = recorded_plans(ROOT,rep,opts['updates'],method,case['sender_load_mbps'])
                                run_player_arm(args,group,arm,opts['updates'],seed,control=control,replay=replay)
                            else:
                                run_player_arm(args,group,arm,opts['updates'],seed,control=control,begin_tcp=begin_tcp,
                                               ping_divisor=case.get('ping_divisor',1))
                        send(router,'finish')
                        restore = read(router,'restored')
                        if len(restore['steps']) != control['step_count'] or router.wait(timeout=15):
                            raise ValueError('Router restoration or phase count failed')
                        save(folder/'router.json',restore)
                    run = json.loads((arm/'run.json').read_text())
                    manifest = list(read_rows(arm/'manifest.csv'))
                    if method == 'saglu-app-ping':
                        audit_players(arm,run,manifest,100)
                    offers = [(r['message_id'],r['app_due_offset_ns']) for r in manifest if r['receiver']=='0']
                    socket_rows = list(read_rows(arm/'socket-access.csv'))
                    if ([r['message_id'] for r in socket_rows] != [r[0] for r in offers]
                            or len(offers)!=opts['updates'] or schedule is not None and offers!=schedule):
                        raise ValueError('Offer identity, count or matched timing mismatch')
                    schedule = offers
                    state['completed'].append(folder.name)
                    save(out/'campaign.json',state)
        state.update(status='complete',queues_restored=True)
    except BaseException as exc:
        state.update(status='failed',error=str(exc))
        raise
    finally:
        save(out/'campaign.json',state)
    return 0
