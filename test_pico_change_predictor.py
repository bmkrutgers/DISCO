import unittest

from pico_change_predictor import ChangePredictor, WeightedPlans, oldest_probe_ns


def sample(t, ref):
    return dict(reference=ref, decision_router_ns=t+12, probe_age_ns={'a': 12, 'b': 8})


class PredictorTests(unittest.TestCase):
    def test_weighted_answer_keeps_all_intervals_and_delayed_reports_are_causal(self):
        ms = 1_000_000
        model = WeightedPlans(('a', 'b'), 'session')
        def observation(t, ref):
            values = (20*ms, 0) if ref == 'a' else (0, 20*ms)
            return dict(reference=ref, decision_router_ns=t, probe_age_ns={'a':0, 'b':0},
                        delay_ns=dict(zip('ab', values)), schema='pico.delay.v1', session='session',
                        version=t, clock='CLOCK_MONOTONIC', expires_router_ns=t+40*ms,
                        hold_ns=dict(zip('ab', reversed(values))))
        switches = [10, 30, 60, 100, 150, 210, 280]
        last = 'a'
        for t in switches:
            for stamp, ref in [(t-1, last), (t+1, 'b' if last=='a' else 'a')]:
                vector = observation(stamp*ms, ref)
                model.observe(vector, stamp*ms)
            last = ref
        forecast = model.snapshot
        intervals = [b-a for a,b in zip(switches, switches[1:])]
        period = sum((i+1)*d*ms for i,d in enumerate(intervals))//sum(range(1,7))
        self.assertEqual(forecast.next_switch, 280*ms+period)
        self.assertEqual(forecast.changes, 7)
        when = forecast.next_switch + forecast.uncertainty
        self.assertEqual(model.choose(forecast, None, when, 40*ms, False)[:4],
                         (0, [0,20000], 'ready', 'weighted'))
        for bad in (None, dict(vector, withdrawn=True), observation(0,'a')):
            model.observe(bad, when)
        self.assertIs(model.snapshot, forecast)
        # New delays with an unresolved reference still refine the numerical forecast.
        v = observation(when,'b')
        model.observe(dict(v, reference=None, hold_ns=None), when)
        self.assertNotEqual(model.snapshot.current, forecast.current)
        self.assertEqual(model.snapshot.changes, 7)

    def test_adaptive_recovery_sends_to_both_receivers_after_rejected_ack(self):
        self.check_sender_recovery(adaptive=True)

    def test_fixed_cadence_recovers_after_rejected_ack(self):
        self.check_sender_recovery(adaptive=False)

    def check_sender_recovery(self, adaptive):
        import csv
        from contextlib import ExitStack
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import patch
        import disco_udp
        model = WeightedPlans(('a','b'), 'test')
        recovery = []
        def choose(now, recovering):
            recovery.append(recovering)
            vector = None
            if len(recovery) == 1:
                vector = dict(schema='pico.delay.v1', session='test', clock='CLOCK_MONOTONIC',
                              reference='b', decision_router_ns=now, expires_router_ns=now+40_000_000,
                              version=1, probe_age_ns=dict(a=0,b=0), delay_ns=dict(a=0,b=2_000_000),
                              hold_ns=dict(a=2_000_000,b=0))
                model.observe(vector, now)
            ref, holds, status, origin, expiry, ver = model.choose(model.snapshot, vector, now, 40_000_000, True, recovering)
            return ref, holds, dict(pico_status=status, plan_origin=origin, valid_until_ns=expiry,
                                    pico_version=ver, decision_ns=now)
        with TemporaryDirectory() as tmp, ExitStack() as stack:
            clients = ['127.0.0.2', '127.0.0.3']
            sendto = stack.enter_context(patch.object(disco_udp.socket, 'socket')).return_value.__enter__.return_value.sendto
            batch = stack.enter_context(patch('disco_batch.BatchPlans'))
            # The measured plan expires at the kernel. Subsequent reports are missing.
            batch.return_value.commit.side_effect = [False, True, True, True]
            stack.enter_context(patch.object(disco_udp,'verify_egress'))
            stack.enter_context(patch.object(disco_udp,'collect_receipts'))
            args = SimpleNamespace(source='127.0.0.1', clients=clients, interface='lo',
                                   mode='disco', updates=4, packets=1, interval_ms=40, feedback_wait_ms=1,
                                   adaptive_probes=adaptive, weighted_recovery=not adaptive,
                                   require_batch_plan=True, manifest=Path(tmp)/'offers.csv',
                                   output=Path(tmp)/'receipts.csv')
            disco_udp.server(args, live_plan=choose)
            self.assertEqual(recovery, [False, True, True, True])
            for ip in clients:
                messages = [disco_udp.DATA.unpack_from(data)[2] for (data, peer), _ in sendto.call_args_list
                            if peer[0] == ip]
                self.assertEqual(messages, [2,3,4])
            with args.manifest.open() as stream:
                statuses = [r['pico_status'] for r in csv.DictReader(stream) if r['receiver']=='0']
            self.assertEqual(statuses, ['expired','ready','ready','ready'])

    def test_switch_prediction_uses_only_past_probe_times(self):
        predictor = ChangePredictor()
        for t, ref in [(5,'a'), (95,'a'), (105,'b'), (195,'b'), (205,'a'), (305,'a')]:
            predictor.observe(sample(t, ref))
        self.assertIsNone(predictor.next_ns)
        predictor.observe(sample(315, 'b'))
        # Midpoints 100, 200, 310. Intervals 100, 110 receive weights 1, 2.
        self.assertEqual(predictor.next_ns, 416)
        self.assertEqual(predictor.margin_ns, 6)
        self.assertFalse(predictor.at_risk(399, 10))
        self.assertTrue(predictor.at_risk(400, 10))
        self.assertFalse(predictor.at_risk(423, 0))
        for invalid in (None, sample(320, None), sample(314, 'a'),
                        dict(sample(350,'a'), withdrawn=True)):
            predictor.observe(invalid)
        self.assertEqual(predictor.last_probe, 315)
        self.assertEqual(oldest_probe_ns(sample(315, 'b')), 315)

    def test_abstains_on_irregular_intervals(self):
        predictor = ChangePredictor()
        for t, ref in [(90,'a'), (110,'b'), (190,'b'), (210,'a'), (490,'a'), (510,'b')]:
            predictor.observe(sample(t, ref))
        self.assertIsNone(predictor.next_ns)
        self.assertFalse(predictor.at_risk(700, 100))
