"""Check the cross-folder handoff without touching an Emulab allocation."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

import experiment_control as control


class QueueIntegration(unittest.TestCase):
    def test_worker_recovers_and_processes_requests(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            cli = root/'experiment_control.py'
            shutil.copyfile(control.__file__, cli)
            (root/'run_two_probe_suite.py').write_text('def scale_controllers(): return []\n')
            if os.name == 'nt':
                # Production uses Linux flock. Only the test guest substitutes it.
                (root/'fcntl.py').write_text('LOCK_EX=1\nLOCK_NB=2\ndef flock(*a): pass\n')
            stub = root/'pico-xdp-emulab'/'pico-beacon-stub'
            stub.mkdir(parents=True)
            (stub/'run_stub.py').write_text(
                "import sys\ndef ssh(*args):\n"
                "    return [sys.executable, '-c', "
                "\"from pathlib import Path; p=Path('accessible'); "
                "available=p.exists(); p.touch(); raise SystemExit(0 if available else 255)\"]\n")
            (root/'emulab-16.json').write_text('{"nodes":{},"user":"test"}')
            (root/'run_pico_scale.py').write_text(
                "import sys\nfrom pathlib import Path\n"
                "out = Path(sys.argv[sys.argv.index('--output')+1])\n"
                "out.mkdir(parents=True)\n(out/'arguments').write_text(str(sys.argv))\n"
                "print('finished test campaign')\n")
            queue = root/'experiment-queue'
            old = queue/'20000101-000000-00000000'
            old.mkdir(parents=True)
            (old/'claimed.json').write_text('{}')
            (old/'state.json').write_text('{"status":"running","results":"old-results"}')

            jobs = []
            for updates in ('1000', '500'):
                reply = subprocess.check_output([sys.executable, str(cli), 'submit', '--updates', updates],
                                                text=True)
                jobs.append(queue/reply.strip().split()[-1])
            env = dict(os.environ, HOME=folder, USERPROFILE=folder)
            proc = subprocess.Popen([sys.executable, str(cli), 'worker'], env=env)
            try:
                deadline = time.monotonic()+30
                while time.monotonic() < deadline:
                    self.assertIsNone(proc.poll(), 'worker exited early')
                    if all((job/'state.json').exists() and
                           control.read_json(job/'state.json')['status'] in ('complete','failed')
                           for job in jobs):
                        break
                    time.sleep(.1)
                states = [control.read_json(job/'state.json') for job in jobs]
                self.assertEqual(sorted(state['status'] for state in states), ['complete','failed'])
                self.assertEqual(control.read_json(old/'state.json')['status'], 'interrupted')
                self.assertEqual(control.read_json(old/'state.json')['results'], 'old-results')
                self.assertEqual(len(list((root/'results').iterdir())), 1)
                for job, state in zip(jobs, states):
                    self.assertFalse((job/'queued.json').exists())
                    self.assertTrue((job/'claimed.json').is_file())
                    status = subprocess.check_output([sys.executable, str(cli), 'status', job.name], text=True)
                    self.assertIn(state['status'], status)
                    if state['status'] == 'complete':
                        args = (root/state['results']/'arguments').read_text()
                        self.assertIn('--compare-two-probe', args)
                        self.assertIn('--path-changes', args)
                        self.assertIn(str(json.loads((job/'claimed.json').read_text())['updates']), args)
                        self.assertIn('finished test campaign', status)
                    else:
                        self.assertFalse((root/state['results']).exists())
                        self.assertIn('255', status)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)
