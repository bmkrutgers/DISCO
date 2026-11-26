import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import run_pico_disco  # Make the deployed PICO modules available.
from pico_scheduled_probes import ProbeCalendar, TargetTables
from score_scheduled_probes import score


class ScheduledProbes(unittest.TestCase):
    def test_checked_pair_publishes_before_the_predicted_offer(self):
        from collections import deque
        from threading import Event
        from unittest.mock import Mock
        from pico_scheduled_probes import BEACON, pump
        ms = 1_000_000
        now = [1000*ms]
        replies = deque()
        sock = Mock()
        def send(data):
            token,seq,_ = BEACON.unpack(data)
            replies.append(BEACON.pack(token,seq,now[0]))
        sock.send.side_effect = send
        sock.recv.side_effect = lambda size: replies.popleft()
        def select(socks, writers, errors, timeout):
            if replies:
                return [sock],[],[]
            now[0] += max(1,round(timeout*1e9))
            return [],[],[]
        def clocks():
            return {'sink-1':dict(dict.fromkeys(('t1','t2','t3','t4'),now[0]),low=0,high=0)}
        calendar = ProbeCalendar(40*ms,10*ms,150*ms)
        cfg = dict(_probe_calendar=calendar,session='00'*16,bursts=1,max_age_ms=1000)
        output = Mock()
        with patch('pico_scheduled_probes.time.monotonic_ns',side_effect=lambda: now[0]), \
             patch('pico_scheduled_probes.select.select',side_effect=select):
            pump(cfg,{sock:'sink-1'},clocks,Event(),output,None)
        report, = output.put_nowait.call_args.args
        self.assertEqual([s['status'] for s in report['samples']],['ok','ok'])
        self.assertLess(now[0],report['scheduled_tick_ns']-60*ms)

    def test_match_update_and_invalidate_on_change_loss_or_withdrawal(self):
        def vector(version, ref='sink-1'):
            return dict(reference=ref,version=version,expires_router_ns=100+version)
        cache = TargetTables()
        first, latest = vector(1), vector(2)
        cache.publish((5,1),first,5)
        cache.publish((5,2),latest,6)
        self.assertIs(cache.choose((6,1),latest,10),latest)
        self.assertIs(cache.choose((5,1),latest,10),first)
        for replacement in (vector(3,'sink-2'),None,dict(latest,withdrawn=True)):
            cache.publish((5,1),first,10)
            cache.publish((5,2),replacement,20)
            self.assertIs(cache.choose((5,1),replacement,30),replacement)
        cache.publish((5,1),first,90)
        self.assertIs(cache.choose((5,1),latest,102),latest)

    def test_scheduled_cadence_uses_actual_departure_order(self):
        import csv
        times = {'sink-1':[1_000_000,4_000_000,3_000_000]}
        with TemporaryDirectory() as work:
            folder = Path(work)
            run_pico_disco.save_cadence(folder,times,{'sink-1':3},scheduled=True)
            with (folder/'probe-cadence.csv').open() as stream:
                row = next(csv.DictReader(stream))
            self.assertEqual(float(row['median_gap_ms']),1.5)
            self.assertEqual(int(row['beacons_attempted']),3)
            with self.assertRaisesRegex(ValueError,'Nonmonotonic'):
                run_pico_disco.save_cadence(folder,times,{'sink-1':3})

    def test_phase_and_pair_offsets(self):
        ms = 1_000_000
        cal = ProbeCalendar(40*ms, 10*ms, 150*ms)
        cal.start(0)
        with patch('pico_scheduled_probes.time.monotonic_ns', return_value=105*ms):
            tick = cal.reserve(123, 1000)
        idx = (tick-cal.origin)//cal.period
        self.assertEqual(cal.identifiers(idx-1), (0,0))
        self.assertEqual(cal.identifiers(idx), (123,1))
        self.assertEqual(cal.identifiers(idx+999), (123,1000))
        self.assertEqual(cal.identifiers(idx+1000), (0,0))
        events = list(cal.sends(idx, {'fast':5*ms, 'slow':25*ms}))
        fast1, fast2, slow1, slow2 = events
        self.assertEqual(fast1[0]-slow1[0],20*ms)
        self.assertEqual(slow2[0]-slow1[0],10*ms)
        self.assertEqual(fast2[0]+5*ms, tick-cal.clock_margin)
        self.assertEqual(slow2[0]+25*ms, tick-cal.clock_margin)
        together = list(cal.sends(idx, {'fast':5*ms,'slow':25*ms}, per_path=False))
        self.assertEqual(together[0][0], together[2][0])
        self.assertEqual(together[1][0], together[3][0])
        self.assertEqual(together[1][0], (fast2[0]+slow2[0])//2)
        self.assertEqual(together[1][0]-together[0][0], 10*ms)
        self.assertEqual(fast2[1],slow1[1]+1)
        # Only actual offers for this flow adjust the forecast for later pairs.
        cal.observe_offer(999,1,tick+8*ms)
        self.assertEqual(cal.predict(idx+1),tick+40*ms)
        cal.observe_offer(123,1,tick+8*ms)
        self.assertEqual(cal.predict(idx+1),tick+42*ms)

    def test_audit_checks_two_dequeues_and_distinguishes_ready_from_used(self):
        with TemporaryDirectory() as work:
            folder = Path(work)
            (folder/'manifest.csv').write_text(
                'coflow_id,message_id,receiver,created_mono_ns,decision_ns,first_send_ns,plan_origin,pico_version\n'
                '91,1,0,105,106,110,weighted,4\n')
            samples = [dict(seq=i,sink='sink-1',tx_router_ns=t,reply_router_ns=t+4,status='ok')
                       for i,t in [(0,40),(1,50)]]
            event = dict(burst=0,target_coflow=91,target_message=1,scheduled_tick_ns=100,samples=samples,
                         forecast=dict(reference='sink-1',version=5,expires_router_ns=200),
                         published_source_ns=103)
            (folder/'observations.jsonl').write_text(json.dumps(event)+'\n')
            trace = folder/'dequeue.log'
            lines = [f'disco dev=tx scheduled_probe={i} receiver=0 coflow_id=91 message=1 probe_ns={t}\n'
                     for i,t in [(0,42),(1,52)]]
            trace.write_text(''.join(lines))
            summary = score(folder,['sink-1'])
            self.assertEqual(summary['replies'],2)
            self.assertEqual(summary['all_replies_before_tick'],1)
            self.assertEqual(summary['target_table_ready_before_tick'],0)
            self.assertEqual(summary['target_table_ready_before_creation'],1)
            self.assertEqual(summary['used_target_table'],0)
            compact = [line.replace('coflow_id=91 message=1','coflow_id=0 message=0') for line in lines]
            trace.write_text(''.join(compact))
            self.assertEqual(score(folder,['sink-1']),summary)
            (folder/'manifest.csv').write_text(
                'coflow_id,message_id,receiver,created_mono_ns,decision_ns,first_send_ns,pico_version\n'
                '91,1,0,105,106,110,5\n')
            self.assertEqual(score(folder,['sink-1'])['used_target_table'],1)
            trace.write_text(lines[0])
            with self.assertRaisesRegex(ValueError,'Incomplete two-round'):
                score(folder,['sink-1'])
