"""Tests for the three-sink XDP service, forecast lifecycle, and claim audit."""
import contextlib
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from run_pico import BASE, STANDALONE, WORKER, load_inventory, preflight, ssh
sys.path.insert(0, str(STANDALONE))
import service
from audit_claims import audit, classify
from router import BEACON, CLOCK, PORT, calibrate

ROLES = ("sink-1", "sink-2", "sink-3")


def rows(seq, mids=(15,30,50), spread=0.2):
    return [dict(sink=s, seq=seq, status="ok", forward_low_ms=m-spread, forward_mid_ms=m,
                 forward_high_ms=m+spread, tx_router_ns=seq*100_000_000,
                 reply_router_ns=seq*100_000_000+int((m+1)*1e6)) for s,m in zip(ROLES,mids)]


def vector(data, seq=1):
    return service.forecast(data, ROLES, seq, (seq+1)*100_000_000, "session", 4, 500_000_000)


class ServiceTests(unittest.TestCase):
    def test_inventory_and_port(self):
        inv = load_inventory(STANDALONE/"emulab.json")
        self.assertEqual(set(inv["paths"]), set(ROLES))
        cmd = ssh(inv["nodes"], "bmkiitm", "router-2", "hostname")
        self.assertEqual(cmd[cmd.index("-p")+1], "28642")
        self.assertIn("bmkiitm@pc554.emulab.net", cmd)

    def test_preflight_wrong_host_address_ntp(self):
        addr = '[{"addr_info":[{"local":"10.2.1.1"}]}]'
        with patch("run_pico.subprocess.run") as run:
            run.return_value.returncode = 0
            for name, ip, peer, ok in [
                ("router-2", "10.2.1.1", "*peer", True),
                ("pc554", "10.2.1.1", "*peer", False),
                ("router-2", "10.2.1.2", "*peer", False),
                ("router-2", "10.2.1.1", " peer", False)]:
                run.return_value.stdout = f"{name}.experiment\n{addr}\n{peer}"
                args = ({"router-2":("host",28642)}, "user", "router-2", [ip])
                if ok:
                    self.assertEqual(preflight(*args)["ntpq"], peer)
                else:
                    with self.assertRaises(RuntimeError):
                        preflight(*args)

    def test_emulab_vm_and_sink_hostnames(self):
        inv = load_inventory(STANDALONE / "emulab.json")
        router_ips = [path["router_ip"] for path in inv["paths"].values()]
        cases = [
            ("router-2", "pcvm554-1.emulab.net", router_ips, router_ips, None),
            ("router-2", "router-2.slice.emulab.net", router_ips, router_ips, None),
            ("router-2", "pc554.emulab.net", router_ips, router_ips, "returned hostname"),
            ("router-2", "pcvm554-2.emulab.net", router_ips, router_ips, "returned hostname"),
            ("router-2", "pcvm554-1.emulab.net", router_ips, router_ips[:-1], "10.237.3.1"),
            ("sink-1", "pc506.emulab.net", ["10.237.1.2"], ["10.237.1.2"], None),
            ("sink-1", "pc434.emulab.net", ["10.237.1.2"], ["10.237.1.2"], "returned hostname"),
        ]
        for role, host, expected, present, error in cases:
            with self.subTest(role=role, host=host, present=present):
                addr = json.dumps([{"addr_info": [{"local": ip} for ip in present]}])
                reply = subprocess.CompletedProcess([], 0, f"{host}\n{addr}\n*peer", "")
                with patch("run_pico.subprocess.run", return_value=reply):
                    args = (inv["nodes"], inv["user"], role, expected, inv["host_aliases"].get(role, []))
                    if error:
                        with self.assertRaisesRegex(RuntimeError, error):
                            preflight(*args)
                    else:
                        self.assertEqual(preflight(*args)["host"], host)

    def test_normal_inverse_and_overlap(self):
        normal = vector(rows(1))
        self.assertEqual(normal["reference"], "sink-3")
        self.assertEqual(list(normal["hold_ns"].values()), [35_000_000,20_000_000,0])
        reverse = vector(rows(1,(50,30,15)))
        self.assertEqual(reverse["reference"], "sink-1")
        tie = vector(rows(1,(15,50,50)))
        self.assertIsNone(tie["reference"])
        self.assertIsNone(tie["hold_ns"])
        self.assertIsNone(tie["pairs"][-1]["faster"])

    def test_missing_stale_future_and_bad_clock(self):
        data = rows(1)
        self.assertIsNone(vector(data[:-1]))
        self.assertIsNone(vector(data, seq=2))
        data[0]["status"] = "clock-inconsistent"
        self.assertIsNone(vector(data))
        data[0]["status"] = "ok"
        data[1]["reply_router_ns"] = 900_000_000
        self.assertIsNone(vector(data))
        self.assertIsNone(service.forecast(rows(1),ROLES,1,900_000_000,"x",1,5))

    def test_future_measurement_does_not_change_prior_forecast(self):
        v = vector(rows(1))
        self.assertEqual(service.evaluate(rows(1), v)["scored"], 0)
        changed = rows(3,(50,30,15))
        summary = service.evaluate(changed, v)
        self.assertEqual(summary["scored"], 3)
        self.assertAlmostEqual(summary["mae_ms"],70/3)
        self.assertEqual(v["reference"], "sink-3")
        self.assertEqual(service.evaluate(rows(8),v)["scored"],0)

    def test_frozen_baseline_is_scored_on_same_eligible_observations(self):
        initial = vector(rows(1))
        changed = vector(rows(2,(50,30,15)),seq=2)
        data = rows(4,(50,30,15))
        data[-1]["status"] = "missing"
        result = service.evaluate(data,changed,initial["delay_ns"])
        self.assertEqual(result,dict(scored=2,total=3,mae_ms=0,frozen_mae_ms=17.5))

    def test_calibration_loss_and_mismatched_sequence_are_unusable(self):
        token = bytes(range(16))
        with patch("router.socket.socket") as factory:
            sock = factory.return_value.__enter__.return_value
            sock.recv.side_effect = socket.timeout()
            self.assertEqual(calibrate(token,("127.0.0.1",1),required=False),(None,[]))
            sock.recv.side_effect = None
            sock.recv.return_value = CLOCK.pack(token,333,4,5,6)
            with self.assertRaisesRegex(RuntimeError,"Insufficient"):
                calibrate(token,("127.0.0.1",1))

    def test_indexed_app_claims(self):
        data = rows(1)
        evidence = {("session",r["sink"],1):r for r in data}
        seen = set()
        def claim(sink, ms, **kw):
            return dict({"sink":sink,"seq":1,"session":"session","claimed_forward_ns":int(ms*1e6)}, **kw)
        for idx, ms in enumerate((50,30,15)):
            verdict = classify(claim(ROLES[idx],ms),evidence,seen)
            self.assertEqual(verdict,"consistent" if idx==1 else "inconsistent")
        self.assertEqual(classify(claim("sink-1",15),evidence,seen),"duplicate")
        self.assertEqual(classify(claim("sink-2",30,session="old"),evidence,seen),"unverifiable")
        self.assertEqual(classify(claim("sink-3",50,seq=9),evidence,seen),"unverifiable")
        self.assertEqual(classify({},evidence,seen),"invalid")
        data[0]["status"]="missing"
        self.assertEqual(classify(claim("sink-1",15),evidence,set()),"unverifiable")

    def test_audit_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            obs = folder/"observations.jsonl"
            obs.write_text(json.dumps(dict(session="s",samples=rows(1))))
            claims=folder/"claims.jsonl"
            claims.write_text(json.dumps(dict(session="s",sink="sink-1",seq=1,claimed_forward_ns=0))+"\n{")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(dict(audit(folder,claims)),{"inconsistent":1,"invalid":1})

    def test_atomic_feed_revoked_on_loss_and_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg=dict(feed_dir=tmp,session="test")
            filename=Path(tmp)/"test"/"latest.json"
            def state():
                return json.loads(filename.read_text())["status"]
            def stream(_):
                self.assertEqual(state(),"warming")
                yield {"forecast":vector(rows(1))}
                self.assertEqual(state(),"ready")
                yield {"forecast":None}
                self.assertEqual(state(),"unavailable")
                raise RuntimeError("transport failed")
            with patch.object(service,"events",stream), contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError,"transport failed"):
                    service.main(cfg)
            self.assertEqual(state(),"stopped")


class DatagramIntegration(unittest.TestCase):
    def test_three_sinks_two_bursts_over_udp(self):
        self.run_udp(False)

    def test_continuous_reports_share_a_beacon_timeline(self):
        self.run_udp(True)

    def run_udp(self, continuous):
        token = bytes(range(16))
        stopped = threading.Event()
        paths = {}
        def serve(sock, calibration):
            sock.settimeout(.05)
            while not stopped.is_set():
                try:
                    data, peer = sock.recvfrom(128)
                except socket.timeout:
                    continue
                key, seq, sent = BEACON.unpack(data)
                if continuous and calibration:
                    time.sleep(.002)
                rx = time.monotonic_ns()
                packet = (CLOCK.pack(key,seq,sent,rx,time.monotonic_ns()) if calibration
                          else BEACON.pack(key,seq,rx))
                sock.sendto(packet,peer)
        with contextlib.ExitStack() as stack:
            threads=[]
            try:
                for i, role in enumerate(ROLES,2):
                    ip=f"127.0.0.{i}"
                    for port in [PORT,0]:
                        sock=stack.enter_context(socket.socket(socket.AF_INET,socket.SOCK_DGRAM))
                        sock.bind((ip,port))
                        thread=threading.Thread(target=serve,args=(sock,port==0))
                        thread.start()
                        threads.append(thread)
                    paths[role]=dict(router="127.0.0.1",sink=ip,control=sock.getsockname())
                cfg=dict(paths=paths, session=token.hex(), rounds=2 if continuous else 5,
                         hz=100,bursts=5 if continuous else 2,max_age_ms=2000,
                         continuous_probing=continuous)
                module_files = (BASE/"router.py",BASE/"service.py",STANDALONE/"pico.py",
                                STANDALONE/"disco_holds.py")
                cfg["modules"] = {p.name:p.read_text() for p in module_files}
                if continuous:
                    cfg["modules"]["continuous.py"] = (BASE/"continuous.py").read_text()
                with tempfile.TemporaryDirectory() as tmp:
                    cfg["feed_dir"] = tmp
                    result = subprocess.run([sys.executable,"-u","-c",WORKER],
                        input=json.dumps(cfg),capture_output=True,text=True,timeout=30,check=True)
                    output = [json.loads(line) for line in result.stdout.splitlines()]
                    feed = json.loads((Path(tmp)/cfg["session"]/"latest.json").read_text())
                    self.assertEqual(feed["status"],"stopped")
                if continuous:
                    probes = [r for e in output for r in e["samples"] if r["sink"]==ROLES[0]]
                    self.assertEqual([r['seq'] for r in probes], list(range(10)))
                    # The next group started before the previous group's final clock bounds were published.
                    self.assertLess(probes[2]['tx_router_ns'], output[0]['decision_router_ns'])
                else:
                    self.assertEqual([e["score"]["scored"] for e in output],[0,15])
                self.assertEqual([e["forecast"]["version"] for e in output],list(range(1,cfg['bursts']+1)))
                for i,e in enumerate(output):
                    self.assertEqual(set(e["clock_before"]),set(ROLES))
                    self.assertEqual(set(e["clock_after"]),set(ROLES))
                    self.assertEqual({r["seq"] for r in e["samples"]},set(range(i*cfg['rounds'],(i+1)*cfg['rounds'])))
                    self.assertTrue(all(r["status"]=="ok" for r in e["samples"]))
            finally:
                stopped.set()
                for t in threads:
                    t.join()


if __name__ == "__main__":
    unittest.main()
