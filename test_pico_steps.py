import csv
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

import pico_path_steps as steps
from pico_step_metrics import score_steps


class PathChangeTests(unittest.TestCase):
    def test_refused_request_retries_same_step_and_requires_ack(self):
        cfg = dict(session='ab'*16, source='source', step_peer=('router', 100), step_count=1)
        packet = steps.REQUEST.pack(bytes.fromhex(cfg['session']), 1)
        stop = MagicMock()
        stop.wait.return_value = False
        with patch.object(steps.socket, 'socket') as ctor:
            sock = ctor.return_value.__enter__.return_value
            sock.recv.side_effect = [ConnectionRefusedError(), packet]
            self.assertEqual(len(steps.run_schedule(cfg, stop)), 1)
            self.assertEqual([call.args[0] for call in sock.send.call_args_list], [packet, packet])
            sock.send.side_effect = ConnectionRefusedError()
            with self.assertRaisesRegex(RuntimeError, 'path change 1/1') as caught:
                steps.run_schedule(cfg, stop)
            self.assertIsInstance(caught.exception.__cause__, ConnectionRefusedError)

    def test_recovery_counts_every_offer_and_ends_at_next_change(self):
        def step(seq, ms):
            return dict(step=seq, before_ns=ms*10**6, after_ns=(ms+5)*10**6,
                        expected_reference='sink-1' if seq==1 else 'sink-16')
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            with (out/'manifest.csv').open('w', newline='') as mf, (out/'arrival-gaps.csv').open('w', newline='') as af:
                manifest, gaps = csv.writer(mf), csv.writer(af)
                manifest.writerow(['message_id','receiver','decision_ns'])
                gaps.writerow(['message_id','receivers_seen','pico_status','gap_lower_ms',
                               'gap_upper_ms','last_low_ns','last_high_ns'])
                for msg in range(1,31):
                    t = msg*40*10**6
                    manifest.writerow([msg,0,t])
                    row = [msg,16,'ready',0,.5,t+10**6,t+2*10**6]
                    if msg==4:
                        row[1:5] = [0,'withdrawn','','']
                    if msg==5:
                        row[3:5] = [2,3]
                    if msg==6:
                        row[3:5] = ['','']
                    gaps.writerow(row)
            first, second = score_steps(out,[step(1,120),step(2,920)],[], 'disco')
            self.assertEqual((first['skipped'],first['over'],first['unbounded']), (1,1,1))
            self.assertEqual(first['offered_in_change_bracket'],1)
            self.assertEqual(first['first_recovered_update'],7)
            self.assertEqual(first['unconfirmed_before_recovery'],3)
            self.assertEqual((first['recovery_low_ms'],first['recovery_high_ms']), (156,162))
            self.assertIsNone(second['first_recovered_update'])

    def test_router_applies_retried_datagram_once_and_restores(self):
        cfg = dict(session='ab'*16,source='10.0.0.1',gateway='10.0.0.2',step_count=2,
                   branches={'sink-1':dict(router_ip='10.1.0.1',sink_ip='10.1.0.2')})
        sock = MagicMock()
        peer = (cfg['source'],1234)
        sock.recvfrom.side_effect = [(steps.REQUEST.pack(bytes.fromhex(cfg['session']),n),peer)
                                     for n in (1,1,2)]
        commands = []
        def command(*args):
            commands.append(args)
            if 'addr' in args:
                return '[{"ifname":"vlan1"}]'
            if 'route' in args:
                return '[{"dev":"vlan1"}]' if 'from' in args else '[{"dev":"mgmt"}]'
            if 'show' in args:
                active = any('add' in a for a in commands) and not any('del' in a for a in commands)
                return 'qdisc netem 7e01: root' if active else 'qdisc noqueue 0: root'
            return ''
        inp = StringIO('restore\n')
        with patch('pico_disco_worker.command',side_effect=command), patch('pico_disco_worker.emit') as emit, \
                patch.object(steps.sys,'stdin',inp), patch.dict(steps.os.environ,SSH_CONNECTION='1.2.3.4 5 6 7'), \
                patch.object(steps.socket,'socket') as ctor, patch.object(steps.select,'select') as select:
            ctor.return_value.__enter__.return_value = sock
            select.side_effect = [([sock],[],[])]*3 + [([inp],[],[])]
            steps.serve(cfg)
        self.assertEqual([a[-1] for a in commands if 'change' in a], ['20ms','0ms'])
        self.assertEqual(sock.sendto.call_count,3)
        self.assertEqual(emit.call_args.args, ('restored',))
        self.assertEqual([s['delay'] for s in emit.call_args.kwargs['applied']], ['20ms', '0ms'])
