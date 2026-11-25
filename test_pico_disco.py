"""Regressions for the PICO-to-DISCO wire path and calibrated data scoring."""
import csv
from contextlib import ExitStack
import sys
import threading
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import disco_udp as udp
from run_pico_disco import ROLES, STANDALONE, arrival_interval, change_timing, map_router_change, score, start_receivers
sys.path.insert(0, str(STANDALONE))
from service import ReferenceWatch


def vector(version, ref, holds):
    return dict(schema='pico.delay.v1', session='run', clock='CLOCK_MONOTONIC', version=version,
                decision_router_ns=10, expires_router_ns=100, reference=ROLES[ref],
                delay_ns=dict.fromkeys(ROLES, 1), hold_ns=dict(zip(ROLES, holds)))


class Integration(unittest.TestCase):
    def test_busy_sink_retries_common_port_and_preserves_capture_order(self):
        roles = [f'sink-{i}' for i in range(1,17)]
        busy = ('sink-13', udp.PORT)
        owned = set()
        def start(stack, cfg, role, worker, files, out):
            key = role, cfg['data_port']
            if key != busy:
                owned.add(key)
                stack.callback(owned.remove, key)
            return key
        def ready(key):
            return dict(kind='port_busy', role=key[0], port=key[1]) if key == busy else dict(kind='listening')
        cfg = {}
        with ExitStack() as stack, patch('run_pico_disco.start', start), patch('run_pico_disco.read', ready):
            clients = start_receivers(stack, cfg, roles, Path('.'))
            self.assertEqual(clients, [(role, udp.PORT+1) for role in roles])
            self.assertEqual(owned, set(clients))
            self.assertEqual(cfg['data_port'], udp.PORT+1)
        self.assertFalse(owned)

    def test_settling_requires_correct_fresh_publications_through_end(self):
        from pico_recovery import settled_holds
        change = dict(before_ns=10, after_ns=20)
        events = [dict(burst=i, published_source_ns=t, forecast=vector(i+1, 0, [0,35000000,15000000]))
                  for i,t in enumerate([15,30,40,50,60])]
        events[2]['forecast']['hold_ns'][ROLES[1]] += 1000001
        result = settled_holds(events, change)
        self.assertEqual(result['burst'], 4)
        self.assertEqual(result['latency_ms'], [30/1e6,40/1e6])
        self.assertEqual(result['consecutive_publications'], 2)
        events[-1]['forecast']['expires_router_ns'] = 59
        self.assertFalse(settled_holds(events, change)['recovered'])

    def test_router_matches_only_the_target_beacon(self):
        import socket
        import struct
        from router import BEACON, PORT
        from pico_disco_worker import is_trigger_probe
        src, sink = map(socket.inet_aton, ['10.0.0.1','10.0.1.2'])
        beacon = BEACON.pack(bytes(16), 518, 0)
        ip = struct.pack('!BBHHHBBH4s4s', 0x45,0,28+len(beacon),0,0,64,17,0,src,sink)
        udp = struct.pack('!HHHH', 1234,PORT,8+len(beacon),0)
        self.assertTrue(is_trigger_probe(ip+udp+beacon, src,sink,beacon))
        for packet in [b'', ip+udp, ip+udp+BEACON.pack(bytes(16),517,0),
                       ip+udp+BEACON.pack(b'x'*16,518,0), ip+bytes(8)+beacon]:
            self.assertFalse(is_trigger_probe(packet,src,sink,beacon))
        self.assertFalse(is_trigger_probe(ip+udp+beacon,sink,src,beacon))

    def test_phase_requires_entire_bracket_inside_requested_third(self):
        from pico_recovery import phase_placement
        events = [dict(samples=[dict(sink='sink-1',seq=i,tx_router_ns=i*10) for i in range(25)])]
        for lo,hi,expected in [(10,45,'start'),(95,130,'middle'),(180,220,'end'),
                               (70,85,'outside or crosses boundary'),(230,255,'outside or crosses boundary')]:
            self.assertEqual(phase_placement(events,dict(before_ns=lo,after_ns=hi),1), expected)

    def test_change_timing_with_independent_clocks(self):
        clocks = dict(clock_before=dict(t3=900, low=90, high=110),
                      clock_after=dict(t2=1300, low=95, high=105))
        marker = dict(start_ns=1100, end_ns=1110)
        change = map_router_change(marker, clocks)
        self.assertEqual(change, dict(before_ns=990, after_ns=1020))
        event = dict(samples=[dict(sink='sink-1',tx_router_ns=t) for t in (980,1000,1030)],
                     burst=2, published_source_ns=1060, withdrawal=dict(withdrawn_source_ns=1010))
        timing = change_timing([event], change, 3)
        self.assertEqual(timing['withdrawals'][0]['latency_ms'], [-10/1e6, 20/1e6])
        self.assertEqual(timing['new_reference_latency_ms'], [40/1e6, 70/1e6])
        self.assertEqual(timing['sink1_probe_tx_in_window'], 1)
        self.assertEqual(timing['max_sink1_tx_gap_across_window_ms'], 30/1e6)
        with self.assertRaisesRegex(ValueError, 'disjoint'):
            map_router_change(marker, dict(clocks, clock_after=dict(t2=1300, low=115, high=125)))
        with self.assertRaisesRegex(ValueError, 'bracket'):
            map_router_change(dict(start_ns=800,end_ns=1100), clocks)

    def test_source_continues_through_midpoint_without_router_ack(self):
        import pico_disco_worker as worker
        cfg = dict(continuous_change=True, roles=ROLES, branches={r:dict(sink_ip=r) for r in ROLES},
                   source='source',gateway='router',clock_peer=('router',1234),arm='fq',
                   session='00'*16, early_withdrawal=True, bursts=4)
        started = threading.Event()
        def traffic(args, live_plan, stopped):
            started.set()
            self.assertTrue(stopped.wait(5))
        def measurements(cfg, withdraw):
            self.assertTrue(started.wait(5))
            for i in range(4):
                yield dict(burst=i,forecast=vector(i+1,2 if i<2 else 0,[0,0,0]))
        with patch.object(worker,'experiment_routes',return_value='tx0'), \
                patch.object(worker.subprocess,'run'), patch.object(Path,'exists',return_value=False), \
                patch.object(Path,'read_text',return_value=''), \
                patch.object(worker,'command',return_value='qdisc noqueue 0: root refcnt 2'), \
                patch('router.calibrate',return_value=({'low':0,'high':10},[])) as calibrate, \
                patch.object(udp,'server',side_effect=traffic), patch('service.events',side_effect=measurements), \
                patch.object(worker,'acknowledgement',side_effect=AssertionError('unexpected wait')), \
                patch.object(worker,'emit') as emit:
            worker.source(cfg)
        self.assertEqual([c.args[0] for c in emit.call_args_list], ['burst']*4+['data'])
        self.assertEqual(calibrate.call_count,2)
        self.assertEqual(set(emit.call_args.kwargs['change']), {'clock_before','clock_after'})

    def test_withdrawal_requires_two_adjacent_unambiguous_rounds(self):
        prior = dict(vector(5, 2, [35,20,0]), source_seq=10, expires_router_ns=10000)
        fired = []
        watch = ReferenceWatch(prior, fired.append)
        def pair(seq, held_delay, offset=1, calibration=True):
            sent = 100 + seq * 100
            clock = dict(low=-offset, high=offset) if calibration else None
            for sink, delay in [(ROLES[2],50), (ROLES[0],held_delay)]:
                watch.reply(sink,seq,sent,sent+delay,sent+delay+2,clock)
        pair(10,65)               # old sequence
        pair(11,65)
        pair(11,65)               # duplicate
        pair(12,51,offset=2)      # intervals overlap
        pair(13,65,calibration=False)
        pair(15,65)               # a gap does not confirm the reversal
        self.assertFalse(fired)
        pair(14,65)               # both adjacent rounds now have evidence
        pair(16,65)
        self.assertEqual(len(fired),1)
        self.assertEqual(fired[0]['sequences'],[14,15])
        self.assertEqual(fired[0]['sink'], ROLES[0])
        self.assertGreater(fired[0]['min_separation_ns'],0)
        self.assertEqual(udp.pico_plan(dict(prior, withdrawn=True), ROLES, 2000, 1000,
                                       'run','disco'), (0,[0,0,0],'withdrawn'))
        self.assertEqual(udp.pico_plan(prior, ROLES, 2000, 1000,'run','disco')[2], 'ready')

    def test_group_decision_reaches_every_wire_header(self):
        old = vector(5, 2, [35_017_459, 20_081_773, 0])
        new = vector(6, 0, [0, 35_023_261, 15_019_817])
        inputs = iter([(old, 90), (new, 90), (new, 101)])
        def choose():
            v, t = next(inputs)
            ref, holds, status = udp.pico_plan(v, ROLES, t, 1000, 'run', 'disco')
            return ref, holds, dict(decision_ns=t, pico_session='run', pico_version=v['version'],
                                    pico_status=status)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            args = SimpleNamespace(clients=['127.0.0.2','127.0.0.3','127.0.0.4'], source='127.0.0.1',
                                   updates=3, packets=2, interval_ms=1, feedback_wait_ms=1,
                                   output=path/'receipt.csv', manifest=path/'manifest.csv', mode='disco')
            with patch.object(udp, 'verify_egress'), patch.object(udp, 'collect_receipts'), \
                    patch.object(udp.socket, 'socket') as mock_socket:
                udp.server(args, live_plan=choose)
            sock = mock_socket.return_value.__enter__.return_value
            headers = [udp.DATA.unpack_from(call.args[0]) for call in sock.sendto.call_args_list]
            self.assertEqual(len(headers), 18)
            for h in headers:
                ref, holds = [(2,[35000,20000,0]), (0,[0,35000,15000]), (0,[0,0,0])][h[2]-1]
                self.assertEqual((h[3], h[8]), (holds[h[6]], ref))
            with args.manifest.open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual([r['pico_status'] for r in rows[::3]], ['ready','ready','expired'])

    def test_invalid_and_fq_decisions(self):
        v = vector(1, 2, [55_499_999, 20_500_000, 0])
        def plan(value, mode='disco'):
            return udp.pico_plan(value, ROLES, 75, 1000, 'run', mode)
        self.assertEqual(plan(v), (2, [55000,21000,0], 'ready'))
        self.assertEqual(plan(v, 'fq'), (2, [0,0,0], 'ready'))
        self.assertEqual(plan(None)[2], 'unavailable')
        self.assertEqual(plan(dict(v, reference=None, hold_ns=None))[2], 'unresolved')
        self.assertEqual(plan(vector(2, 2, [501_000_000, 0, 0]))[2], 'over-limit')
        with self.assertRaises(ValueError):
            plan(dict(v, session='old'))

    def test_data_bounds_and_loss_accounting(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            def sample(t, offset):
                return dict(t2=t + offset, t3=t + offset, low=offset-10, high=offset+10)
            clocks = {r: 1000000*i for i,r in enumerate(ROLES)}
            events = [dict(burst=i, published_source_ns=t, forecast=vector(i+1, ref, [0,0,0]),
                           clock_before={r:sample(t-10, o) for r,o in clocks.items()},
                           clock_after={r:sample(t+10, o) for r,o in clocks.items()})
                      for i,(t,ref) in enumerate([(20,2), (80,0)])]
            self.assertIsNone(arrival_interval({'rx_mono_low_ns':'49','rx_mono_high_ns':'51'},
                              [sample(30,0), None, sample(70,0)]))
            with (out/'manifest.csv').open('w', newline='') as f:
                wr = csv.writer(f)
                wr.writerow(['coflow_id','message_id','receiver','decision_ns','pico_status','reference_receiver'])
                for m,t,ref in [(1,35,2),(2,85,0),(3,86,0)]:
                    wr.writerow([7,m,0,t,'ready',ref])
            for i,r in enumerate(ROLES):
                with (out/f'client{i}.csv').open('w', newline='') as f:
                    wr = csv.writer(f)
                    wr.writerow(['coflow_id','message_id','receiver','packet_index','timestamp_source',
                                 'client_rx_ns','rx_mono_low_ns','rx_mono_high_ns'])
                    for m in range(1,4):
                        if (m,i) != (3,2):
                            ts = (50 if m == 1 else 88) + clocks[r] + i
                            wr.writerow([7,m,i,0,'kernel_rx',ts,ts,ts])
            result = score(out, events, dict(before_ns=60,after_ns=65))
            self.assertTrue(result['before_and_after_used'])
            before = result['by_send_phase']['before']
            self.assertEqual(before['skew_lower_ms']['p50'], 0)
            self.assertAlmostEqual(before['skew_upper_ms']['p50'], 22 / 1e6)
            after = result['by_send_phase']['after']
            self.assertEqual((after['sent'],after['complete']), (2,1))


if __name__ == '__main__':
    unittest.main()
