"""Own the experiment router queues and record each requested phase transition."""
from contextlib import ExitStack
import json
import os
import select
import socket
import sys
import time


def serve(cfg):
    from pico_disco_worker import command, emit
    from pico_path_steps import REQUEST
    phases = cfg['case']['phases']
    roles = cfg['roles']
    token = bytes.fromhex(cfg['session'])
    def device(ip):
        row, = json.loads(command('ip','-j','-4','addr','show','to',ip+'/32'))
        return row['ifname']
    def route(ip):
        return json.loads(command('ip','-j','route','get',ip))[0]['dev']
    devices = [device(cfg['branches'][r]['router_ip']) for r in roles]
    upstream = device(cfg['gateway'])
    if (len(set([upstream,*devices])) != len(devices)+1 or route(cfg['source']) != upstream
        or route(os.environ['SSH_CONNECTION'].split()[0]) in [upstream,*devices]
        or devices != [route(cfg['branches'][r]['sink_ip']) for r in roles]):
        raise ValueError('Expected dedicated experiment VLANs')
    def tc(*args):
        return command('tc',*args)
    def root(dev):
        return tc('qdisc','show','dev',dev).splitlines()[0]
    def install(stack,dev,handle,kind,*args):
        original = root(dev)
        if not original.startswith('qdisc noqueue 0: root'):
            raise RuntimeError(f'Existing queue on {dev}: {original}')
        tc('qdisc','add','dev',dev,'root','handle',handle,kind,*args)
        def restore():
            if not root(dev).startswith(f'qdisc {kind} {handle} root'):
                raise RuntimeError(f'Queue ownership changed on {dev}')
            tc('qdisc','del','dev',dev,'root','handle',handle)
            if root(dev) != original:
                raise RuntimeError(f'Failed to restore {dev}')
        stack.callback(restore)
    case = cfg['case']
    def forward_args(i,ms):
        args = ['delay',f'{ms}ms']
        if i == 0 and case['jitter']:
            args.extend((f"{case['jitter']}ms",'distribution','normal'))
        if i == 0 and case['loss']:
            args.extend(('loss',f"{case['loss']}%"))
        if i == 0 and case['cross']:
            args.extend(('rate','100mbit'))
        return args
    fwd,rev = phases[0]
    # Use a single class for identical return trajectories.
    trajectories = [tuple(p[1][i] for p in phases) for i in range(len(roles))]
    groups = list(dict.fromkeys(trajectories))
    bands = max(3,len(groups)+1)
    log = []
    with ExitStack() as stack:
        for i,d in enumerate(devices):
            install(stack,d,'7e16:','netem',*forward_args(i,fwd[i]))
        install(stack,upstream,'7d00:','prio','bands',str(bands),'priomap',*([str(bands-1)]*16))
        for j,g in enumerate(groups,1):
            tc('qdisc','add','dev',upstream,'parent',f'7d00:{j:x}','handle',f'7d{j:02x}:',
               'netem','delay',f'{g[0]}ms')
        for i,r in enumerate(roles):
            j = groups.index(trajectories[i])+1
            tc('filter','add','dev',upstream,'parent','7d00:','protocol','ip','pref',str(i+1),
               'u32','match','ip','src',cfg['branches'][r]['sink_ip']+'/32',
               'match','ip','dst',cfg['source']+'/32','flowid',f'7d00:{j:x}')
        sock = stack.enter_context(socket.socket(socket.AF_INET,socket.SOCK_DGRAM))
        sock.bind((cfg['gateway'],0))
        emit('ready',peer=sock.getsockname())
        current = 0
        while True:
            ready,_,_ = select.select([sock,sys.stdin],[],[],600)
            if sys.stdin in ready:
                if sys.stdin.readline().strip() != 'finish' or current != len(phases)-1:
                    raise ValueError('Path schedule interrupted')
                break
            if not ready:
                raise TimeoutError('Router idle')
            data,peer = sock.recvfrom(128)
            if peer[0] != cfg['source'] or len(data)!=REQUEST.size:
                continue
            key,seq = REQUEST.unpack(data)
            if key != token or not 0 < seq < len(phases):
                continue
            if seq == current+1:
                start = time.monotonic_ns()
                for i,d in enumerate(devices):
                    if phases[current][0][i] != phases[seq][0][i]:
                        tc('qdisc','change','dev',d,'root','handle','7e16:','netem',*forward_args(i,phases[seq][0][i]))
                for j,g in enumerate(groups,1):
                    if g[current] != g[seq]:
                        tc('qdisc','change','dev',upstream,'parent',f'7d00:{j:x}','handle',f'7d{j:02x}:',
                           'netem','delay',f'{g[seq]}ms')
                current = seq
                log.append(dict(step=seq,start_ns=start,end_ns=time.monotonic_ns(),delays=phases[seq]))
            if current == seq:
                sock.sendto(data,peer)
        stats = {dev:tc('-s','qdisc','show','dev',dev) for dev in [*devices,upstream]}
    emit('restored',steps=log,stats=stats)
