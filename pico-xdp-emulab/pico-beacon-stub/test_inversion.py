import contextlib
import io
import json
import signal
import tempfile
import unittest
from unittest.mock import patch

from test_service import rows, vector, service
from inversion import invert, switch_result


class InversionTests(unittest.TestCase):
    def test_switch_requires_fresh_complete_post_change_evidence(self):
        data = rows(2, (65, 30, 50))
        event = dict(samples=data, burst=5, forecast=vector(data, seq=2),
                     published_start_ns=300000000, published_end_ns=300020000)
        marker = dict(start_ns=199000000, end_ns=200000000)
        result = switch_result(event, marker)
        self.assertEqual(result["hold_ms"], {"sink-1": 0, "sink-2": 35, "sink-3": 15})
        self.assertEqual((result["latency_low_ms"], result["latency_high_ms"]), (100, 101.02))
        self.assertIsNone(switch_result(event, dict(marker, end_ns=200000001)))
        event["published_end_ns"] = event["forecast"]["expires_router_ns"] + 1
        self.assertIsNone(switch_result(event, marker))

    def test_restores_original_delay_when_measurement_fails(self):
        active = [15]
        def emulate(*args):
            if args[:4] == ("ip", "-j", "-4", "addr"):
                return '[{"ifname":"eth1"}]'
            if args[:4] == ("ip", "-j", "-4", "route"):
                return '[{"dev":"eth1"}]'
            if args[0] == "tc":
                return f"qdisc netem 20: root refcnt 2 limit 1000 delay {active[0]}ms"
            self.assertEqual(args[:5], ("sudo", "-n", "tc", "qdisc", "change"))
            active[0] = int(args[-1][:-2])
        paths = {"sink-1":{"router":"10.237.1.1","sink":"10.237.1.2"}}
        with patch("inversion.command", side_effect=emulate), patch.object(
                signal, "SIGHUP", 1, create=True), patch("signal.signal"):
            with self.assertRaisesRegex(ValueError, "measurement failed"):
                with invert(paths):
                    self.assertEqual(active[0], 65)
                    raise ValueError("measurement failed")
            self.assertEqual(active[0], 15)

    def test_change_occurs_between_publications(self):
        active = []
        @contextlib.contextmanager
        def change(_):
            active.append(True)
            try:
                yield {"start_ns": 100, "end_ns": 101}
            finally:
                active.pop()
        def stream(cfg):
            for burst in range(4):
                self.assertEqual(bool(active), burst >= 2)
                v = vector(rows(1, (65,30,50) if active else (15,30,50)))
                v["expires_router_ns"] = 10**20
                yield dict(burst=burst, forecast=v)
        with tempfile.TemporaryDirectory() as folder, patch("inversion.invert",change), patch.object(
                service, "events",stream), contextlib.redirect_stdout(io.StringIO()) as output:
            service.main(dict(feed_dir=folder,session="example",inversion=True,paths={},bursts=4))
        log = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([bool(e["inversion"]) for e in log], [False,False,True,True])
        self.assertFalse(active)
