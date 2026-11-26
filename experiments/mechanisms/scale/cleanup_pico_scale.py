"""Inspect or clean an interrupted 16-receiver PICO scale run from its Ubuntu controller."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def argv(path):
    return os.fsdecode((path / 'cmdline').read_bytes()).rstrip('\0').split('\0')


def owned_processes(cfg):
    matches = {}
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            args = argv(proc)
            exe = Path(os.readlink(proc/'exe').split(' (deleted)')[0]).name
            if not args or not args[0]:
                continue
            env = (proc/'environ').read_bytes().split(b'\0')
            if (('SUDO_USER='+cfg['user']).encode() not in env and
                    proc.stat().st_uid != cfg['uid'] and
                    (proc/'loginuid').read_text().strip() != str(cfg['uid'])):
                continue
            cwd = Path(os.readlink(proc/'cwd').split(' (deleted)')[0])
            staged = cwd.parent == Path('/tmp') and cwd.name.startswith('disco-pico-')
            kind = None
            if exe.startswith('python') and len(args)>3 and args[1:3]==['-u','-c']:
                code = digest(args[3])
                if code==cfg['boot'] and staged:
                    kind = 'worker'
                elif code==cfg['stub'] and cfg['role'].startswith('sink-'):
                    kind = 'XDP stub'
            elif exe in ('dash','bash','sh') and cfg['role']=='router-2' and len(args)>2 and args[1]=='-c' and digest(args[2])==cfg['router']:
                kind = 'router delay guard'
            elif staged and exe.startswith('python') and args[1:4]==['-u','disco_udp.py','client']:
                kind = 'receiver'
            elif staged and cfg['role'] in ('sink-1','sink-15') and args[0] in ('./server','./client') and exe==args[0][2:]:
                kind = 'TCP simulator'
            if kind:
                start = (proc/'stat').read_text().rsplit(')',1)[1].split()[19]
                matches[int(proc.name)] = (kind,start)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    return matches


def command(*args):
    return subprocess.check_output(args,text=True,timeout=10).strip()


def node(cfg):
    import pwd
    cfg['uid'] = pwd.getpwnam(cfg['user']).pw_uid
    role = cfg['role']
    mgmt = json.loads(command('ip','-j','route','get',os.environ['SSH_CONNECTION'].split()[0]))[0]['dev']
    links = []
    for addr, handle, kinds in cfg['links']:
        rows = json.loads(command('ip','-j','-4','addr','show','to',addr+'/32'))
        if len(rows)!=1 or rows[0]['ifname']==mgmt:
            raise RuntimeError(f'{addr} did not identify a dedicated experiment interface')
        links.append((rows[0]['ifname'],handle,kinds))
    live = owned_processes(cfg)
    apply = cfg['apply']
    for pid,(kind,_) in live.items():
        print(f'{kind} pid {pid}')
    if apply and live:
        for sig, grace in ((signal.SIGTERM,8),(signal.SIGKILL,2)):
            current = owned_processes(cfg)
            for pid,identity in live.items():
                if current.get(pid)==identity:
                    try:
                        os.kill(pid,sig)
                    except ProcessLookupError:
                        pass
            until = time.monotonic()+grace
            while time.monotonic()<until and owned_processes(cfg):
                time.sleep(.25)
            if not owned_processes(cfg):
                break
        if owned_processes(cfg):
            raise RuntimeError('workers still active; run cleanup again after they exit')
    dirty = bool(owned_processes(cfg))
    for dev,handle,kinds in links:
        if handle:
            # Use plain tc output: custom DISCO options can break tc JSON rendering.
            def root():
                return [s.split()[:4] for s in command('tc','qdisc','show','dev',dev).splitlines()
                        if ' root ' in s+' ']
            q = root()
            if len(q)==1 and q[0][2]==handle and q[0][1] in kinds:
                print(f'{dev}: found {q[0][1]} {handle}')
                if apply:
                    command('tc','qdisc','del','dev',dev,'root','handle',handle)
                q = root()
            if len(q)!=1 or q[0][2]!='0:' or (role=='router-2' and q[0][1]!='noqueue'):
                print(f'{dev}: non-default root {q}')
                dirty = True
        else:
            link = json.loads(command('ip','-j','-d','link','show','dev',dev))[0]
            xdp = link.get('xdp',{})
            if xdp.get('attached') not in (None,False,'off','none') or xdp.get('prog') or xdp.get('mode',0):
                dirty = True
                print(f'{dev}: XDP attachment still present')
    if role=='source' and Path('/sys/module/sch_disco').exists():
        print('sch_disco loaded')
        if apply and not dirty and not any(s.startswith('qdisc disco ') for s in command('tc','qdisc','show').splitlines()):
            command('rmmod','sch_disco')
        dirty |= Path('/sys/module/sch_disco').exists()
    if role.startswith('sink-'):
        ports = command('ss','-Hlun','sport','=','49002')
        if ports:
            dirty = True
            print('receiver UDP port 49002 is occupied')
    if role=='sink-15':
        listeners = command('ss','-Hlnt').splitlines()
        if any(line.split()[3].rsplit(':',1)[-1] in cfg['tcp_ports'] for line in listeners):
            print('simulator TCP listening port still occupied')
            dirty = True
    return int(dirty)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory',type=Path,default=Path(__file__).resolve().parents[3] / 'emulab-16.json')
    parser.add_argument('--apply',action='store_true',help='stop matching workers and restore experiment queues')
    args = parser.parse_args()
    if sys.platform!='linux':
        parser.error('run from the Ubuntu controller')
    from run_pico_disco import BOOT, PICO, load_inventory
    from run_pico_reference import ROUTER
    from run_stub import ssh
    from cross_traffic import PORTS
    root = Path(__file__).resolve().parents[3]
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            cmd = argv(proc)
            if proc.stat().st_uid==os.getuid() and Path(cmd[0]).name.startswith('python'):
                if any(Path(a).name=='run_pico_scale.py' and (proc/'cwd'/a).resolve()==root/'run_pico_scale.py' for a in cmd[1:]):
                    print(f'Controller PID {proc.name} is still running. Stop it with Ctrl+C or kill -INT {proc.name}, then retry.')
                    return 2
        except (OSError, IndexError):
            continue
    inv = load_inventory(args.inventory)
    paths = inv['paths']
    links = {'source':[('10.237.0.1','d15c:',('fq','disco'))],
             'router-2':[(paths[r]['router_ip'],h,('netem',)) for r,h in [('sink-1','7e01:'),('sink-16','7e16:')]]}
    links.update({r:[(v['sink_ip'],None,())] for r,v in paths.items()})
    code = Path(__file__).read_text(encoding='utf-8')
    def visit(role):
        cfg = dict(role=role,links=links[role],apply=args.apply,user=inv['user'],
                   tcp_ports=[str(port) for port in PORTS],
                   boot=digest(BOOT),stub=digest((PICO/'stub.py').read_text()),router=digest(ROUTER))
        remote = 'sudo -n env SSH_CONNECTION="$SSH_CONNECTION" python3 - --node ' + shlex.quote(json.dumps(cfg))
        try:
            r = subprocess.run(ssh(inv['nodes'],inv['user'],role,remote),input=code,text=True,
                               stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=70)
            return role,r.returncode,r.stdout.strip()
        except (OSError,subprocess.TimeoutExpired) as exc:
            return role,2,str(exc)
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(visit,links))
    for role,rc,detail in results:
        print(f'{role}: {detail + " | " if detail else ""}{"clean" if rc==0 else "needs attention"}')
    if any(rc for _,rc,_ in results):
        return 1
    print('All 18 nodes checked. Ready to restart.')
    return 0


if __name__=='__main__':
    if sys.argv[1:2]==['--node']:
        raise SystemExit(node(json.loads(sys.argv[2])))
    raise SystemExit(main())
