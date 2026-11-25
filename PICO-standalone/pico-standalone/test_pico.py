import json
import os
import random
import socket
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import pico
import run_pico
from disco_holds import compute_holds


class TrustedFeedbackTests(unittest.TestCase):
    def rows(self, delays):
        rows = {}
        router = (0, 65000, 75000)
        for i, delay in enumerate(delays):
            # Host clocks have signed offsets from the common clock.
            sink_offset = (i-1)*700000
            tx = 1_000_000_000
            rx = tx + delay + 70000 - sink_offset
            low, high = pico.delay_interval(tx, rx, router, (0, sink_offset-1000, sink_offset+1000))
            self.assertLessEqual(low, delay)
            self.assertGreaterEqual(high, delay)
            rows[f"sink-{i+1}"] = dict(status="ok", tx_ns=tx, available_ns=tx+delay+2_000_000,
                                       estimate_ns=(low+high)//2, low_ns=low, high_ns=high)
        return rows

    def test_reference_switch_and_recovery(self):
        for version, (delays, ref, holds) in enumerate([
                ([15,30,50], "sink-3", [35,20,0]), ([70,30,50], "sink-1", [0,40,20]),
                ([15,30,50], "sink-3", [35,20,0])], 1):
            rows = self.rows([d*10**6 for d in delays])
            event = pico.snapshot(rows, 1_100_000_000, version, "test")
            self.assertEqual(list(event["delay_ns"].values()), [d*10**6 for d in delays])
            reference, advice = compute_holds(event["delay_ns"])
            self.assertEqual((reference, list(advice.values())), (ref, [h*10**6 for h in holds]))

    def test_incomplete_or_future_reports(self):
        rows = self.rows([10, 20, 30])
        self.assertIsNone(pico.snapshot(rows, 1_000_000_000, 1, "test"))
        rows["sink-2"] = {"status":"missing"}
        self.assertIsNone(pico.snapshot(rows, 2_000_000_000, 1, "test"))

    def test_clock_offset_intervals(self):
        rand = random.Random(43)
        for _ in range(300):
            d, r, s = (rand.randrange(1_000_000) for _ in range(3))
            low, high = pico.delay_interval(100, 100+d+r-s, (0,r-150,r+350), (0,s-75,s+500))
            self.assertLessEqual(low, d)
            self.assertGreaterEqual(high, d)

    def test_short_delay_with_negative_clock_midpoint(self):
        # Known forward delay 200 ns. Asymmetric calibration yields [-800, 300].
        row = pico.measure(1000, 1200, 2500, (0,0,1000), (0,0,100))
        self.assertEqual((row["raw_clock_low_ns"], row["raw_clock_high_ns"]), (-800,300))
        self.assertEqual((row["low_ns"], row["high_ns"], row["estimate_ns"]), (0,300,150))
        self.assertIsNotNone(pico.snapshot({"sink":row}, 2600, 1, "test"))

    def test_echo_bounds_and_clock_errors(self):
        offset = (0,0,0)
        row = pico.measure(1000, 1550, 1800, offset, (0,0,500))
        self.assertEqual((row["low_ns"], row["high_ns"]), (550,800))
        for rx, reported in [(900,1500), (2000,1500), (1200,900)]:
            row = pico.measure(1000, rx, reported, offset, offset)
            self.assertEqual(row["status"], "clock-error")
            self.assertIsNone(row["estimate_ns"])
            self.assertIsNone(pico.snapshot({"sink":row}, 2100, 1, "test"))

    def test_udp_collect_rejects_old_sequence(self):
        token = bytes(range(16))
        def echo(server, seq):
            data, peer = server.recvfrom(128)
            key, idx = pico.QUERY.unpack(data)
            self.assertEqual((key,idx), (token,seq))
            for response_seq in (seq-1, seq):
                server.sendto(pico.REPLY.pack(key, response_seq, time.time_ns()), peer)
        offsets = {"router-2": (0,0,0)}
        sockets = {}
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=3) as pool:
            tasks = []
            for i in range(3):
                server = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                server.bind(("127.0.0.1", 0))
                server.settimeout(2)
                client = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                client.connect(server.getsockname())
                sink = f"sink-{i+1}"
                offsets[sink] = (0,0,0)
                sockets[client] = sink
                tasks.append(pool.submit(echo, server, 7))
            rows = pico.collect(sockets, token, 7, offsets)
            for task in tasks:
                task.result()
        self.assertTrue(all(row["status"] == "ok" for row in rows.values()))
        self.assertIsNotNone(pico.snapshot(rows, time.time_ns(), 1, "test"))

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux kernel RX timestamps")
    def test_local_udp_and_publisher(self):
        paths = {f"sink-{i}": dict(router_ip=f"127.0.{i}.1", sink_ip=f"127.0.{i}.2") for i in range(1,4)}
        def local_command(inv, role, module, *args):
            return [sys.executable, "-u", str(run_pico.BASE / module), *args]
        with tempfile.TemporaryDirectory() as tmp, patch.object(run_pico, "command", local_command), patch.dict(
                os.environ, SSH_CONNECTION="127.0.0.1 12345 127.0.0.1 22"):
            folder = Path(tmp)
            run_pico.run({"paths":paths}, 3, folder, "01"*16)
            vectors = [json.loads(v) for v in (folder/"delays.jsonl").read_text().splitlines()]
            self.assertEqual([r["version"] for r in vectors], [1,2,3])
            self.assertTrue(all(set(r["delay_ns"]) == set(paths) for r in vectors))


if __name__ == "__main__":
    unittest.main()
