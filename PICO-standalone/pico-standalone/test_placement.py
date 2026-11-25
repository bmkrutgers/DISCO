import io
import json
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, redirect_stdout
from unittest.mock import patch

import placement_flow as flow
import placement_net as net
from run_placement import NAMES, cases, score, switch_phases


class PlacementTests(unittest.TestCase):
    def test_hidden_switch_uses_measured_slowest(self):
        rows = [dict(sink="sink-2",phase=phase,forecast_ms=30,actual_ms=delay,
                     pred_ref="sink-3",actual_ref=ref)
                for phase,delay,ref in [("baseline",30,"sink-3"),("baseline",30,"sink-3"),
                                        ("hidden",60,"sink-2"),("hidden",48,"sink-3")]]
        result = switch_phases(rows, 2)
        self.assertEqual(result["baseline"]["wrong_slowest"], 0)
        self.assertEqual(result["hidden"]["picked_3_when_2_slowest"], 1)
        self.assertEqual(result["hidden"]["measured"], {"sink-2":1,"sink-3":1})

    def test_source_waits_for_switch_ack(self):
        events = []
        class Control:
            def readline(self):
                events.append("wait")
                return "CONTINUE\n"
        with patch.object(flow,"udp") as udp, patch.object(flow.sys,"stdin",Control()), patch.object(flow.time,"sleep"):
            udp.return_value.__enter__.return_value.sendto.side_effect = (
                lambda data, peer: events.append(flow.HEADER.unpack_from(data)[1]))
            flow.source(bytes(16),4,"127.0.0.1","127.0.0.1",2)
        self.assertEqual(events, [0,1,2,"wait",3,4])

    def test_all_six_cases_and_independent_scoring(self):
        configs = list(cases())
        self.assertEqual(len(configs), 6)
        for label, pre, post in configs:
            base = [50,30,15] if label.startswith("inverted") else [15,30,50]
            self.assertEqual(pre, [base[0] + (20 if label.endswith("before") else 0), *base[1:]])
            self.assertEqual(post, [20 if label.endswith("after") else 0, 0, 0])
            ticks = [10**9, 2*10**9]
            estimates = dict(zip(NAMES, [x*10**6 for x in pre]))
            records = [dict(seq=i, decision_ns=t-1, forecast_ns=estimates if i else None,
                            tx_ns=dict.fromkeys(NAMES,t), observations={
                                n:dict(available_ns=t+d+100,low_ns=d,high_ns=d) for n,d in estimates.items()})
                       for i,t in enumerate(ticks)]
            arrivals = {n:{str(i):t+(pre[j]+post[j])*10**6 for i,t in enumerate(ticks)}
                        for j,n in enumerate(NAMES)}
            before = dict.fromkeys((*NAMES,"router-2"),(0,0,0))
            after = dict.fromkeys(before,(3*10**9,0,0))
            rows = score(records, arrivals, before, after)
            self.assertEqual([r["error_ms"] for r in rows], [-post[0],0,0])
            self.assertEqual(rows[0]["pred_ref"], "sink-1" if label.startswith("inverted") else "sink-3")
            del arrivals["sink-1"]["1"]
            with self.assertRaises(ValueError):
                score(records, arrivals, before, after)

    def test_kernel_queue_guard_restores_partial_change(self):
        queues = [("eth1","1000","15ms"),("eth2","1000","30ms"),("eth3","1000","50ms")]
        def change(dev, limit, delay):
            if dev == "eth2" and delay == "40ms":
                raise RuntimeError("injected failure")
        with patch.object(net, "root_delay", side_effect=queues), patch.object(net,"change",side_effect=change) as calls, \
                patch.object(net, "socket"), patch.object(net.sys,"stdin",io.StringIO("[35,40,50]\n")), \
                redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
            net.router(["a","b","c"])
        self.assertEqual([c.args for c in calls.call_args_list[-3:]], list(reversed(queues)))

    def test_router_forecasts_next_ordinary_update(self):
        key = bytes(range(16))
        ready = threading.Event()
        class Output(io.StringIO):
            def flush(self):
                if self.getvalue().startswith("READY\n"):
                    ready.set()
        output = Output()
        cfg = dict(paths={}, offsets={"router-2":(0,0,0)}, router_ingress="127.0.0.1", source_ip="127.0.0.1")
        def report(sock):
            for seq in range(3):
                packet, peer = sock.recvfrom(2048)
                self.assertEqual(flow.HEADER.unpack_from(packet), (key,seq))
                self.assertEqual(len(packet),512)
                sock.sendto(flow.REPORT.pack(key,seq,flow.time.time_ns()),peer)
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=4) as pool, redirect_stdout(output):
            jobs = []
            for i,n in enumerate(NAMES, 2):
                ip = f"127.0.0.{i}"
                s = stack.enter_context(flow.udp(ip, 0 if i == 2 else flow.PORT))
                if i == 2:
                    stack.enter_context(patch.object(flow, "PORT", s.getsockname()[1]))
                s.settimeout(3)
                jobs.append(pool.submit(report,s))
                cfg["paths"][n] = dict(router_ip="127.0.0.1",sink_ip=ip)
                cfg["offsets"][n] = (0,0,0)
            jobs.append(pool.submit(flow.router,key,2,cfg))
            self.assertTrue(ready.wait(2))
            flow.source(key,2,"127.0.0.1","127.0.0.1")
            for job in jobs:
                job.result(timeout=4)
        rows = [json.loads(s) for s in output.getvalue().splitlines()[1:]]
        self.assertIsNone(rows[0]["forecast_ns"])
        for prev, curr in zip(rows,rows[1:]):
            for n,r in prev["observations"].items():
                self.assertLessEqual(r["available_ns"],curr["decision_ns"])
                self.assertEqual(curr["forecast_ns"][n], (r["low_ns"]+r["high_ns"])//2)
