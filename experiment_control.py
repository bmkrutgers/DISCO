"""Submit DISCO experiments from either side of the VirtualBox shared folder."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid


ROOT = Path(__file__).resolve().parent
QUEUE = ROOT / 'experiment-queue'
PROFILES = {'two-probe': '--compare-two-probe', 'adaptive': '--compare-adaptive-probes',
            'plan-policies': '--compare-plan-policies'}


def write_json(path, value):
    temp = path.with_name('.' + path.name + '.' + uuid.uuid4().hex)
    try:
        temp.write_text(json.dumps(value, indent=2) + '\n', encoding='utf-8')
        os.replace(temp, path)
    finally:
        if temp.exists():
            temp.unlink()


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def experiment_args(request, output):
    profile = request['profile']
    if profile not in PROFILES or set(request) != {'profile','updates','repeats','deadline_ms',
                                                    'cross_mbps','changes','step_seconds'}:
        raise ValueError('Unknown experiment profile or settings')
    for name, minimum in {'updates': 1, 'repeats': 1, 'deadline_ms': 1,
                          'cross_mbps': 0, 'step_seconds': 1}.items():
        value = request[name]
        if type(value) is not int or value < minimum:
            raise ValueError('Invalid ' + name)
    if request['updates'] > (1000 if profile == 'plan-policies' else 5000):
        raise ValueError('Update count exceeds the campaign runner limit')
    if request['deadline_ms'] not in (15,25) or type(request['changes']) is not bool:
        raise ValueError('Invalid deadline or path-change setting')
    if profile == 'plan-policies' and not request['changes']:
        raise ValueError('The plan-policies runner requires path changes')
    if request['changes'] and request['updates']*40 < 2000 + 1000*request['step_seconds']:
        raise ValueError('Run is too short to include a path change')
    if request['cross_mbps'] and request['updates'] < 25:
        raise ValueError('Cross traffic needs at least 25 updates')
    args = [sys.executable, '-u', str(ROOT/'run_pico_scale.py'), PROFILES[profile],
            '--updates', str(request['updates']), '--repeats', str(request['repeats']),
            '--completion-budget-ms', str(request['deadline_ms']),
            '--cross-traffic-mbps', str(request['cross_mbps']), '--output', str(output)]
    if request['changes']:
        args += ['--path-changes', '--step-interval-s', str(request['step_seconds'])]
    return args


def submit(settings):
    job_id = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S-') + uuid.uuid4().hex[:8]
    experiment_args(settings, ROOT/'results'/job_id)
    job = QUEUE/job_id
    job.mkdir(parents=True)
    write_json(job/'queued.json', settings)
    print('Queued', job_id)


def check_access():
    # Use the same user, key options, host keys and allocation as the campaign.
    sys.path.insert(0, str(ROOT/'pico-xdp-emulab'/'pico-beacon-stub'))
    from run_stub import ssh
    inventory = read_json(ROOT/'emulab-16.json')
    subprocess.run(ssh(inventory['nodes'], inventory['user'], 'source', 'sudo -n true'),
                   check=True, timeout=20, stdin=subprocess.DEVNULL)


def worker():
    import fcntl
    from run_two_probe_suite import scale_controllers
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    QUEUE.mkdir(exist_ok=True)
    # Local guest fs supports flock even if the shared folder does not.
    with open(Path.home()/'.disco-experiment-worker.lock','a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for claim in QUEUE.glob('*/claimed.json'):
            state = claim.parent/'state.json'
            if not state.exists() or read_json(state)['status'] == 'running':
                previous = read_json(state) if state.exists() else {}
                previous.update(status='interrupted', finished=time.time(),
                                detail='Worker restarted. Inspect the campaign before retrying.')
                write_json(state, previous)
        while not stopping:
            requests = sorted(QUEUE.glob('*/queued.json'))
            busy = bool(requests and list(scale_controllers()))
            write_json(QUEUE/'worker.json', {'unix_time':time.time(), 'status':'manual campaign active' if busy else 'idle'})
            if busy or not requests:
                time.sleep(2)
                continue
            request = requests[0]
            job = request.parent
            claim = job/'claimed.json'
            request.rename(claim)
            output = ROOT/'results'/('live-'+job.name)
            state = {'status':'running','started':time.time(),'results':output.relative_to(ROOT).as_posix()}
            write_json(job/'state.json', state)
            try:
                cmd = experiment_args(read_json(claim), output)
                with (job/'console.log').open('x',encoding='utf-8') as log:
                    print('Checking Emulab source access',file=log,flush=True)
                    # Capture SSH errors directly in the job log.
                    subprocess.run([sys.executable,str(Path(__file__).resolve()),'check-access'],
                                   cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=30)
                    if stopping:
                        state.update(status='interrupted', finished=time.time())
                        write_json(job/'state.json', state)
                        break
                    with subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log,
                                          stderr=subprocess.STDOUT) as runner:
                        interrupted = False
                        while runner.poll() is None:
                            write_json(QUEUE/'worker.json', {'unix_time':time.time(),'status':'running','job':job.name})
                            if stopping and not interrupted:
                                runner.send_signal(signal.SIGINT)
                                interrupted = True
                            time.sleep(2)
                        state['exit_code'] = runner.returncode
                if interrupted:
                    state['status'] = 'interrupted'
                else:
                    state['status'] = 'complete' if runner.returncode == 0 else 'failed'
                    campaign = output/'campaign.json'
                    if runner.returncode == 2 and campaign.is_file() and read_json(campaign).get('status') == 'partial':
                        state['status'] = 'partial'
            except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
                state.update(status='failed', detail=str(exc))
            state['finished'] = time.time()
            write_json(job/'state.json', state)
        write_json(QUEUE/'worker.json', {'unix_time':time.time(),'status':'stopped'})


def status(job_id):
    heart = QUEUE/'worker.json'
    if heart.exists():
        h = read_json(heart)
        age = max(0, round(time.time()-h['unix_time']))
        print('Worker:', h['status'] if age < 45 else 'offline or stale', f'(heartbeat {age}s ago)')
    else:
        print('Worker: no heartbeat yet')
    if job_id and not re.fullmatch(r'\d{8}-\d{6}-[a-f0-9]{8}', job_id):
        raise ValueError('Invalid job ID')
    jobs = [QUEUE/job_id] if job_id else sorted(QUEUE.glob('[0-9]*'), reverse=True)[:8]
    for job in jobs:
        if not job.is_dir():
            raise ValueError('Unknown job')
        state = read_json(job/'state.json') if (job/'state.json').exists() else {'status':'queued'}
        print(job.name, json.dumps(state))
        if job_id and (job/'console.log').exists():
            from collections import deque
            with (job/'console.log').open(encoding='utf-8', errors='replace') as log:
                print(''.join(deque(log, maxlen=12)),end='')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest='action', required=True)
    add = subs.add_parser('submit')
    add.add_argument('--profile', choices=PROFILES, default='two-probe')
    add.add_argument('--updates', type=int, default=1000)
    add.add_argument('--repeats', type=int, default=1)
    add.add_argument('--deadline-ms', type=int, choices=(15,25), default=15)
    add.add_argument('--cross-mbps', type=int, default=100)
    add.add_argument('--stable', dest='changes', action='store_false')
    add.add_argument('--step-seconds', type=int, default=5)
    subs.add_parser('status').add_argument('job_id', nargs='?')
    subs.add_parser('worker')
    subs.add_parser('check-access')
    args = vars(parser.parse_args())
    action = args.pop('action')
    if action == 'submit':
        submit(args)
    elif action == 'status':
        status(args['job_id'])
    elif action == 'worker':
        worker()
    else:
        check_access()


if __name__ == '__main__':
    main()
