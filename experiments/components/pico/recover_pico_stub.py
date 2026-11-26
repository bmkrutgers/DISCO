"""Release a failed DISCO arm's XDP stub after verifying its process, kernel link and session."""
import argparse
import json
import os
from pathlib import Path
import secrets
import select
import shlex
import signal
import socket
import struct
import subprocess
import sys
import time


def attached_program(dev):
    row, = json.loads(subprocess.check_output(['ip','-j','-d','link','show','dev',dev]))
    xdp = row.get('xdp')
    if not xdp or xdp.get('attached') in ('off', 'none') or xdp.get('mode') == 0:
        return None
    prog_id = xdp.get('prog', {}).get('id') or xdp.get('prog_id') or xdp.get('id')
    if not prog_id or xdp.get('attached') not in ('generic', 'skb') and xdp.get('mode') != 2:
        raise RuntimeError(f'Cannot verify a generic XDP program on {dev}: {xdp}')
    return int(prog_id)


def confirms_session(address, session):
    probe = struct.Struct('!16sIQ')
    response = struct.Struct('!16sIQQQ')
    seq = secrets.randbits(32)
    stamp = time.monotonic_ns()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect(address)
        sock.settimeout(.5)
        for _ in range(2):
            try:
                sock.send(probe.pack(session, seq, stamp))
                reply = sock.recv(128)
            except (socket.timeout, ConnectionRefusedError):
                continue
            if len(reply) == response.size and response.unpack(reply)[:3] == (session, seq, stamp):
                return True
    return False


def owns_stub(proc, prog_id, cfg):
    args = (proc/'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    if (len(args) != 6 or args[1:3] != [b'-u', b'-c'] or args[3] != cfg['stub'].encode()
            or args[5] != cfg['source'].encode()):
        return False
    management = args[4].decode()
    sockets = set()
    link_found = False
    for fd in (proc/'fd').iterdir():
        target = os.readlink(fd)
        if target.startswith('socket:['):
            sockets.add(target[8:-1])
        elif 'bpf-link' in target.replace('_', '-'):
            fields = dict(line.split(':',1) for line in (proc/'fdinfo'/fd.name).read_text().splitlines() if ':' in line)
            if fields.get('prog_id','').strip() == str(prog_id):
                link_found = True
    if not link_found:
        return False
    for line in (proc/'net/udp').read_text().splitlines()[1:]:
        cols = line.split()
        addr, port = cols[1].split(':')
        if cols[9] in sockets and socket.inet_ntoa(struct.pack('=I', int(addr,16))) == management:
            if confirms_session((management, int(port,16)), bytes.fromhex(cfg['session'])):
                return True
    return False


def recover(cfg):
    rows = json.loads(subprocess.check_output(['ip','-j','-4','addr','show','to',cfg['sink']+'/32']))
    dev, = [r['ifname'] for r in rows if any(a['local']==cfg['sink'] for a in r['addr_info'])]
    prog_id = attached_program(dev)
    if prog_id is None:
        print(f'{dev} has no attached XDP program.')
        return
    if not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        raise RuntimeError('The sink needs Python with pidfd support to release a verified stub')
    print(f'Checking {dev}, XDP program {prog_id}, against failed session {cfg["session"]}.', flush=True)
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if not (proc/'cmdline').read_bytes().startswith(b'/usr/bin/python3\0-u\0-c\0'):
                continue
            pidfd = os.pidfd_open(int(proc.name))
        except (FileNotFoundError, ProcessLookupError):
            continue
        try:
            if not owns_stub(proc, prog_id, cfg):
                continue
            if attached_program(dev) != prog_id:
                raise RuntimeError(f'Attachment on {dev} changed during verification')
            signal.pidfd_send_signal(pidfd, signal.SIGTERM)
            if not select.select([pidfd], [], [], 5)[0]:
                raise RuntimeError('Verified stub did not exit within five seconds')
            if attached_program(dev) is not None:
                raise RuntimeError(f'{dev} still has an attached program after the verified stub exited')
            print(f'Released failed PICO stub PID {proc.name}; verified {dev} is clear.')
            return
        except (FileNotFoundError, ProcessLookupError):
            continue
        finally:
            os.close(pidfd)
    raise RuntimeError(f'Owner of XDP program {prog_id} on {dev} did not match the failed PICO session; left attached.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('arm', type=Path)
    parser.add_argument('sink')
    args = parser.parse_args()
    from run_pico_disco import PICO, load_inventory, ROOT, ssh
    arm = json.loads((args.arm/'run.json').read_text())
    campaign = json.loads((args.arm.parents[1]/'campaign.json').read_text())
    inv = load_inventory(ROOT/'emulab-16.json')
    if (arm['status'] != 'failed' or campaign['status'] != 'failed' or arm['topology'] != inv
            or args.sink not in inv['paths'] or not (args.arm/(args.sink+'-xdp.log')).is_file()):
        parser.error('Expected a failed arm on this allocation that attempted XDP on the selected sink')
    cfg = dict(stub=(PICO/'stub.py').read_text(), source=(PICO/'beacon.h').read_text()+'\n'+(PICO/'ingress.c').read_text(),
               session=arm['session'], sink=inv['paths'][args.sink]['sink_ip'])
    code = Path(__file__).read_text()
    cmd = ssh(inv['nodes'], inv['user'], args.sink, 'exec sudo -n /usr/bin/python3 -c '+shlex.quote(code)+' --remote')
    try:
        result = subprocess.run(cmd, input=json.dumps(cfg), text=True, timeout=45)
    except subprocess.TimeoutExpired:
        sys.exit(f'SSH recovery on {args.sink} timed out. Check the interface before restarting.')
    if result.returncode:
        sys.exit(f'Recovery on {args.sink} did not complete (SSH exit {result.returncode}).')


if __name__ == '__main__':
    if sys.argv[1:] == ['--remote']:
        recover(json.load(sys.stdin))
    else:
        main()
