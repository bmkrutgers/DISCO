import csv
import json
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from xml.etree import ElementTree

import disco_udp
from pico_scale_metrics import score_static, summarize
from run_pico_disco import arrival_interval


class ScaleTests(unittest.TestCase):
    def test_grouped_beacons_trace_detects_data_inside_round_and_missing_round(self):
        from run_pico_disco import verify_beacon_rounds
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'dequeue.log'
            group = 'disco dev=tx probe_round=0 receivers=2 first_ns=3000 last_ns=5000\n'
            path.write_text(group+'disco dev=tx coflow=8 dequeue_ns=6000\n')
            result = verify_beacon_rounds(path, 2, {0,1}, {0})
            self.assertEqual((result['max_dequeue_span_us'],result['missing_rounds']), (2,1))
            with self.assertRaisesRegex(ValueError,'Missing'):
                verify_beacon_rounds(path, 2, {0,1}, {1})
            path.write_text(group+'disco dev=tx coflow=8 dequeue_ns=4000\n')
            with self.assertRaisesRegex(ValueError,'Interleaved'):
                verify_beacon_rounds(path, 2, {0}, {0})

    def test_clock_index_preserves_missing_calibration_and_intervals_on_boundaries(self):
        from pico_access_metrics import map_access_clock
        stamps = [dict(t2=t,t3=t+2,low=10,high=20) for t in (10,30,50,70,90)]
        for clocks in (stamps, [stamps[0], stamps[1], None, stamps[3], stamps[4]]):
            mapped = map_access_clock(clocks, arrival_interval)
            for t in range(5,100):
                row = dict(rx_mono_low_ns=str(t), rx_mono_high_ns=str(t+1))
                self.assertEqual(mapped(row), arrival_interval(row, clocks))

    def test_payload_visible_before_release_preserves_normal_callback(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp)/'capture.csv'
            args = SimpleNamespace(duration_s=None, output=str(output), bind='127.0.0.1',
                                   receiver=0, clock_map=False, access_capture=True, observe_access=True)
            target = 1500
            packet = (disco_udp.DATA.pack(disco_udp.DATA_MAGIC, 1, 1, 0, 0, 1, 0, 2, 1, 1)
                      + disco_udp.ACCESS.pack(b'DDP1', target).ljust(64, bytes(1)))
            with patch.object(disco_udp.socket, 'socket'), \
                    patch.object(disco_udp, 'receive_packet', return_value=(packet, ('127.0.0.1', 1234), 42)), \
                    patch.object(disco_udp.select, 'select', side_effect=[([1], [], []), KeyboardInterrupt()]), \
                    patch.object(disco_udp.time, 'monotonic_ns', side_effect=[1000,1100,2000,2100,2200]):
                disco_udp.client(args)
            with output.open() as stream:
                row, = csv.DictReader(stream)
            self.assertLess(int(row['payload_visible_mono_ns']), target)
            self.assertGreaterEqual(int(row['app_access_mono_ns']), target)

    def test_deadline_scores_count_all_offers_and_keep_joint_thresholds_separate(self):
        from pico_access_metrics import deadline_counts
        rows = [dict(status='bounded', gap_high_ms=g, completion_high_ms=t)
                for g, t in [(1,15), (1,25), (1.01,10), (0.9,25.01)]]
        rows.append(dict(status='missing'))
        scores = deadline_counts(rows)
        self.assertEqual([scores[k] for k in ('offered','aligned','timely_15ms','joint_15ms',
                                               'timely_25ms','joint_25ms')], [5,3,2,1,3,2])

    def test_cloudex_counts_updates_once_and_uses_the_rolling_window(self):
        ddp = disco_udp.AdaptiveRelease(16)
        def update(message, final_flag):
            for _ in range(15):
                ddp.receipt(12,message,0)
            ddp.receipt(12,message,final_flag)
        update(0,2)
        self.assertEqual(ddp.observations,0)
        for msg in range(1,1000):
            update(msg,int(msg <= 11))
        self.assertEqual(ddp.headroom_ns,20_000_000)
        update(1000,0)
        self.assertEqual(ddp.headroom_ns,20_005_000)
        update(1001,0)
        self.assertEqual(ddp.late_count,10)
        self.assertEqual(ddp.headroom_ns,20_000_000)

    def test_qdisc_registers_batch_plan_handler_for_runtime_changes(self):
        # The Python ACK mock cannot detect a missing kernel dispatch entry.
        c = (Path(__file__).resolve().parents[1] / 'experiments/components/sender/kernel/sch_disco.c').read_text()
        ops = c.split('static struct Qdisc_ops fq_qdisc_ops', 1)[1].split('};', 1)[0]
        self.assertRegex(ops, r'\.change\s*=\s*disco_change_plan\s*,')
        handler = c.split('static int disco_change_plan(', 1)[1].split('\n}', 1)[0]
        self.assertIn('disco_commit_plan(', handler)

    def test_local_qdisc_request_layout_and_kernel_ack(self):
        import disco_batch as batch
        import errno
        import struct
        with patch.object(batch.socket,'if_nametoindex',return_value=9), \
                patch.object(batch.socket,'AF_NETLINK',16,create=True), \
                patch.object(batch.socket,'NETLINK_ROUTE',0,create=True), \
                patch.object(batch.socket,'socket') as socket_factory:
            sock = socket_factory.return_value
            sock.recvfrom.side_effect = [(batch.HEADER.pack(20,2,0,seq,55)+struct.pack('=i',err),(0,0))
                                         for seq,err in enumerate([0,-getattr(errno,'ETIME',62),-errno.EINVAL],1)]
            with patch.object(errno,'ETIME',getattr(errno,'ETIME',62),create=True):
                plans = batch.BatchPlans('tx0','10.237.0.1')
                args = 9, 17, 1, 15, [10000]*15+[0], 9999
                self.assertTrue(plans.commit(*args))
                wire,peer = sock.sendto.call_args.args
                self.assertEqual(peer,(0,0))
                self.assertEqual(batch.HEADER.unpack_from(wire), (len(wire),36,5,1,0))
                self.assertEqual(batch.TCMSG.unpack_from(wire,16), (0,0,0,9,0xd15c0000,0xffffffff,0))
                self.assertEqual(struct.unpack_from('=HH',wire,48),(100,2))
                self.assertEqual(struct.unpack_from('=HH',wire,52),(96,0x3000))
                self.assertEqual(batch.PLAN.unpack_from(wire,56),
                                 (bytes([10,237,0,1]),9,17,9999,1,16,15,*([10000]*15),0))
                self.assertFalse(plans.commit(*args))
                with self.assertRaises(OSError):
                    plans.commit(*args)
                plans.close()

    def test_plan_must_be_acknowledged_before_first_datagram(self):
        import disco_batch
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(source='127.0.0.1', interface='tx0', require_batch_plan=True,
                                   clients=[f'127.0.0.{i+2}' for i in range(16)], updates=4, packets=1,
                                   mode='disco', interval_ms=1, feedback_wait_ms=1,
                                   output=root/'rx.csv', manifest=root/'manifest.csv')
            from time import monotonic_ns
            statuses = iter(['ready','expired','ready','ready'])
            order = []
            def choose():
                return 15, [10000]*15+[0], dict(decision_ns=monotonic_ns(), pico_status=next(statuses),
                                               pico_version=5, pico_session='test', valid_until_ns=2**63)
            def commit(flow, msg, count, ref, holds, expiry):
                self.assertEqual((ref,holds), (15,[10000]*15+[0]))
                order.append(('commit',msg))
                return msg != 3
            def send(data, peer):
                order.append(('send',disco_udp.DATA.unpack_from(data)[2]))
            with patch.object(disco_batch,'BatchPlans') as plans, patch.object(disco_udp,'verify_egress'), \
                    patch.object(disco_udp,'collect_receipts'), patch.object(disco_udp.socket,'socket') as sock:
                plans.return_value.commit.side_effect = commit
                sock.return_value.__enter__.return_value.sendto.side_effect = send
                disco_udp.server(args,live_plan=choose)
            self.assertEqual(order,[('commit',1)]+[('send',1)]*16+[('commit',3),('commit',4)]+[('send',4)]*16)
            with args.manifest.open() as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows),64)
            for r in rows:
                if r['pico_status']=='ready':
                    self.assertLessEqual(int(r['plan_ack_ns']),int(r['first_send_ns']))
                else:
                    self.assertEqual((r['plan_ack_ns'],r['first_send_ns']),('',''))

    def test_static_reports_reach_controller_only_after_collection(self):
        import pico_disco_worker as worker
        from threading import Event
        sent = Event()
        output = StringIO()
        cfg = dict(roles=['sink-1','sink-16'], branches={r:dict(sink_ip=r) for r in ['sink-1','sink-16']},
                   source='source', gateway='router', session='test', arm='fq', static_updates=1, early_withdrawal=False)

        def traffic(*args, **kwargs):
            sent.set()

        def measurements(cfg, withdraw):
            yield dict(session='test', burst=0, forecast=None, samples=[1])
            self.assertTrue(sent.wait(3))
            self.assertEqual(output.getvalue(), '')
            yield dict(session='test', burst=1, forecast=None, samples=[2])

        with TemporaryDirectory() as tmp, redirect_stdout(output), \
                patch.object(worker, 'Path', side_effect=lambda name: Path(tmp)/name), \
                patch.object(worker, 'experiment_routes', return_value='tx'), \
                patch.object(worker, 'command', return_value='qdisc noqueue 0: root refcnt 2'), \
                patch.object(disco_udp, 'server', side_effect=traffic), \
                patch('service.events', side_effect=measurements):
            for name in ('manifest.csv', 'receipts.csv'):
                (Path(tmp)/name).touch()
            worker.source(cfg)
            from run_pico_disco import collect_static
            from pico_report_transfer import send_file
            from unittest.mock import Mock
            capture = StringIO()
            capture.write(json.dumps(dict(kind='capture', metadata={'status': 'closed'})) + '\n')
            csv_path = Path(tmp)/'rx.csv'
            csv_path.write_bytes(b'abc\r\n')
            send_file(csv_path, capture)
            capture.seek(0)
            client = SimpleNamespace(stdin=StringIO(), stdout=capture, wait=Mock(return_value=0))
            src = SimpleNamespace(stdout=StringIO(output.getvalue()))
            dest = Path(tmp)/'result'
            dest.mkdir()
            _, events = collect_static(dest, src, [client], cfg)
            self.assertEqual(client.stdin.getvalue(), 'finish\n')
            self.assertEqual((dest/'client0.csv').read_bytes(), b'abc\r\n')
            self.assertEqual([e['burst'] for e in events], [0, 1])
            self.assertEqual([json.loads(s)['samples'] for s in
                              (dest/'observations.jsonl').read_text().splitlines()], [[1], [2]])

    def test_interrupted_report_is_never_published(self):
        from pico_report_transfer import BLOCK, receive_file, send_file
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'original'
            path.write_bytes(b'x' * (2 * BLOCK + 1))
            wire = StringIO()
            send_file(path, wire)
            lines = wire.getvalue().splitlines(keepends=True)
            for case, damaged in [('missing', lines[:-1]), ('truncated', [lines[0][:10]]),
                                  ('lost_block', lines[1:])]:
                dest = Path(tmp)/case
                with self.assertRaises(ValueError):
                    receive_file(StringIO(''.join(damaged)), dest)
                self.assertFalse(dest.exists())

    def test_sixteen_copies_and_sixteenth_reference_on_wire(self):
        with TemporaryDirectory() as temp:
            args = SimpleNamespace(clients=[f'127.0.0.{i+2}' for i in range(16)],
                                   updates=1, packets=1, interval_ms=40, feedback_wait_ms=1,
                                   source='127.0.0.1', path_us=[0]*15+[10000], bucket_us=1000,
                                   mode='disco', data_port=49003, output=Path(temp)/'receipts.csv', manifest=None)
            with patch.object(disco_udp, 'verify_egress'), patch.object(disco_udp, 'collect_receipts') as collect, \
                    patch.object(disco_udp.socket, 'socket') as socket:
                disco_udp.server(args)
            sock = socket.return_value.__enter__.return_value
            self.assertEqual([c.args[1] for c in sock.sendto.call_args_list], [(ip,49003) for ip in args.clients])
            self.assertTrue(all(call.kwargs['data_port']==49003 for call in collect.call_args_list))
            headers = [disco_udp.DATA.unpack_from(c.args[0]) for c in sock.sendto.call_args_list]
            self.assertEqual([(h[6], h[7], h[8], h[3]) for h in headers],
                             [(i, 16, 15, 10000 if i < 15 else 0) for i in range(16)])

    def test_gap_cdf_counts_loss_and_missing_clocks(self):
        roles = [f'sink-{i+1}' for i in range(16)]
        clocks = dict.fromkeys(roles, dict(t2=0, t3=0, low=0, high=100))
        end = dict.fromkeys(roles, dict(t2=100000000, t3=100000000, low=0, high=100))
        events = [dict(clock_before=clocks, clock_after=end)]
        with TemporaryDirectory() as temp:
            out = Path(temp)
            for arm in ('disco', 'fq'):
                trial = out/'rep-01'/arm
                trial.mkdir(parents=True)
                with (trial/'manifest.csv').open('w', newline='') as stream:
                    w = csv.writer(stream)
                    w.writerow(['coflow_id','message_id','receiver','packet_count','pico_status','reference_receiver'])
                    for i in range(16):
                        for msg in range(3):
                            w.writerow([1,msg,i,1,'ready',15])
                for i in range(16):
                    with (trial/f'client{i}.csv').open('w', newline='') as stream:
                        w = csv.writer(stream)
                        w.writerow(['coflow_id','message_id','receiver','timestamp_source','packet_index',
                                    'client_rx_ns','rx_mono_low_ns','rx_mono_high_ns'])
                        t = 1000 if i < 15 else 10001000
                        for msg in range(3):
                            if msg == 2 and i == 15:
                                continue
                            w.writerow([1,msg,i,'kernel_rx',0,t,t,'' if msg == 1 and i == 12 else t])
                m = score_static(trial, events, roles, arrival_interval)
                self.assertEqual((m['sent'], m['delivered'], m['gap_upper_ms']['samples']), (3,2,1))
                self.assertAlmostEqual(m['gap_upper_ms']['p99'], 10.0001)
                (trial/'metrics.json').write_text(json.dumps(m))
                (trial/'run.json').write_text('{"status":"partial"}')
            summarize(out)
            self.assertEqual(len((out/'comparison.csv').read_text().splitlines()), 3)
            ElementTree.parse(out/'arrival-gap-cdf.svg')
