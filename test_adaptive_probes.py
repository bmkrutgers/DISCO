import time
import unittest
from collections import deque
from contextlib import nullcontext
from unittest.mock import patch

from pico_adaptive_probes import AdaptiveProbes
from run_pico_disco import PICO  # Load the live runner's PICO module path.
from continuous import reports
from router import BEACON, PICO_SLOT_BASE


class AdaptiveTests(unittest.TestCase):
    def test_round_budget_and_common_delay(self):
        ms = 1_000_000
        policy = AdaptiveProbes(0, 40*ms)
        def report(tx, extra):
            return [dict(sink=i, status='ok', tx_router_ns=tx, reply_router_ns=tx+(d+extra+1)*ms,
                         forward_mid_ms=d+extra) for i,d in enumerate((10, 140))]
        policy.observe(150*ms, report(0, 0))
        policy.observe(160*ms, report(0, 5))
        self.assertEqual(policy.burst_until, 0)
        times = []
        previous = 0
        for seq in range(24):
            previous = policy.due(seq, previous, previous, 0)
            self.assertEqual(previous//(320*ms), seq//8)
            times.append(previous)
        self.assertTrue(all(10*ms <= b-a <= 50*ms for a,b in zip(times,times[1:])))
        changed = report(200*ms, 0)
        changed[0]['forward_mid_ms'] += 20
        policy.observe(350*ms, changed)
        self.assertGreater(policy.burst_until, 350*ms)

    def test_probe_pump_emits_all_receiver_sequences(self):
        cfg = dict(paths={r:dict(router='source', sink=r, control=(r,0), priority_slot=int(r)) for r in ('0','1')},
                   session='11'*16, rounds=1, bursts=12, hz=25,
                   max_age_ms=1000, report_timeout_ms=500, adaptive_probes=True, application_interval_ms=40)
        def clock(*args, **kwargs):
            t = time.monotonic_ns()
            return dict(t1=t,t2=t,t3=t,t4=t,low=0,high=0), []
        submitted = []
        class Socket:
            def __init__(self):
                self.queue = deque()
            def bind(self, address):
                pass
            def setsockopt(self, level, option, value):
                self.slot = value - PICO_SLOT_BASE
            def connect(self, peer):
                self.delay = 4_000_000 if peer[0]=='0' else 90_000_000
            def send(self, packet):
                token, seq, _ = BEACON.unpack(packet)
                submitted.append((seq, self.slot, len(packet)))
                rx = time.monotonic_ns() + self.delay
                self.queue.append((rx, BEACON.pack(token,seq,rx)))
            def recv(self, size):
                return self.queue.popleft()[1]
        def select(socks, writers, errors, timeout):
            time.sleep(min(.001,timeout))
            return [s for s in socks if s.queue and s.queue[0][0]<=time.monotonic_ns()], [], []
        with patch('continuous.socket.socket', side_effect=lambda *args:nullcontext(Socket())), \
                patch('router.socket.SO_PRIORITY', 12, create=True), \
                patch('continuous.select.select', select), patch('continuous.calibrate', clock):
            observed = list(reports(cfg))
        self.assertEqual(len(observed),12)
        self.assertEqual(submitted, [(seq,slot,28) for seq in range(12) for slot in (0,1)])
        for seq, report in enumerate(observed):
            self.assertEqual(len({r['tx_router_ns'] for r in report['samples']}), 1)
            self.assertEqual({(r['seq'], r['sink'], r['status']) for r in report['samples']},
                             {(seq,'0','ok'), (seq,'1','ok')})
