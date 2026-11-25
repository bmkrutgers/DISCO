import csv
import errno
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import disco_udp
from pico_batch_beacons import batch_beacons, batch_timing
from run_pico_disco import PICO  # Import the same router module as the deployed worker.
from router import BEACON


class BatchBeacons(unittest.TestCase):
    def test_sender_pairs_each_offer_before_planning_and_joins_kernel_egress(self):
        token = bytes(range(16))
        order = []
        class Probe:
            def __init__(self, slot):
                self.slot = slot
                self.replies = []
            def setblocking(self, enabled):
                pass
            def send(self, packet):
                session, msg, tag = BEACON.unpack(packet)
                selftest.assertEqual((session,tag>>32), (token,0x42415443))
                order.append(('beacon',msg,self.slot,tag & 0xffffffff))
                self.replies.append(BEACON.pack(session,msg,12345))
            def recv(self, size):
                if not self.replies:
                    raise BlockingIOError()
                return self.replies.pop()
        selftest = self
        socks = {Probe(i):str(i) for i in range(2)}
        paths = {str(i):dict(priority_slot=i) for i in range(2)}
        def choose():
            order.append(('plan',))
            return 1,[1000,0],dict(pico_status='ready',decision_ns=monotonic_ns(),valid_until_ns=2**63)
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            args = SimpleNamespace(clients=['127.0.0.2','127.0.0.3'], source='127.0.0.1', interface='tx',
                                   mode='disco', updates=2, packets=1, interval_ms=40, feedback_wait_ms=1,
                                   output=out/'rx.csv', manifest=out/'manifest.csv', require_batch_plan=True,
                                   batch_beacons=partial(batch_beacons, paths, token))
            with patch('router.beacon_sockets', return_value=socks), patch('disco_batch.BatchPlans') as kernel, \
                    patch('disco_udp.verify_egress'), patch('disco_udp.collect_receipts'), \
                    patch('disco_udp.socket.socket') as udp:
                kernel.return_value.commit.side_effect = [True,OSError(errno.ENODATA,'round missing')]
                def send(packet, peer):
                    _,flow,msg,_,_,_,slot,*_ = disco_udp.DATA.unpack_from(packet)
                    order.append(('data',msg,slot,flow))
                udp.return_value.__enter__.return_value.sendto.side_effect = send
                disco_udp.server(args, live_plan=choose)
            flow = order[0][3]
            self.assertEqual(order, [('beacon',1,0,flow),('beacon',1,1,flow),('plan',),
                                     ('data',1,0,flow),('data',1,1,flow),
                                     ('beacon',2,0,flow),('beacon',2,1,flow),('plan',)])
            with args.manifest.open() as stream:
                manifest = list(csv.DictReader(stream))
            log = []
            for r in manifest:
                msg,slot = int(r['message_id']),int(r['receiver'])
                t = int(r['created_mono_ns'])+1000
                # Periodic seq=1 is unrelated to message 1.
                log.append(f'disco dev=tx probe_round={msg} first_ns=9 last_ns=10')
                log.append(f'disco dev=tx batch_beacon={flow} message={msg} receiver={slot} probe_ns={t+slot*1000}')
                if msg == 1:
                    log.append(f'disco dev=tx coflow={flow} message=1 receiver={slot} index=0 ready_ns={t+2000} eligible_ns={t+3000} dequeue_ns={t+4000+slot*1000}')
            path = out/'dequeue.log'
            path.write_text('\n'.join(log))
            summary = batch_timing(out, 2)
            self.assertEqual(summary['offered_batches'], 2)
            self.assertEqual(summary['received_beacon_replies'], 4)
            self.assertEqual(summary['last_beacon_to_first_app_dequeue_us']['p50'], 3)
            with (out/'batch-beacon-timing.csv').open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(rows[1]['ready_minus_beacon_us'], '1.0')
            self.assertEqual(rows[2]['app_minus_beacon_us'], '')
            self.assertEqual(rows[2]['plan_status'], 'beacon-incomplete')
            first = int(rows[0]['beacon_dequeue_ns'])
            path.write_text(path.read_text().replace(f'dequeue_ns={first+4000}',f'dequeue_ns={first}'))
            with self.assertRaisesRegex(ValueError,'before its beacon'):
                batch_timing(out, 2)
