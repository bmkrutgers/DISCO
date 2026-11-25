"""Exercise the real three-sink XDP service on private Linux veths and queues."""
import argparse
import contextlib
import json
from pathlib import Path
import secrets
import statistics
import subprocess
import sys

from run_stub import BASE, running_stub

sys.path.insert(0, str(BASE.parent/"pico-standalone"))
from service import events

# Only the test driver knows these impairments. The service sees timestamps.
PHASES = (
    ("normal", [15, 30, 50], 0, None, "sink-3"),
    ("inverted", [50, 30, 15], 0, None, "sink-1"),
    ("step", [15, 65, 50], 0, None, "sink-2"),
    ("return-delay", [15, 65, 50], 30, None, "sink-2"),
    ("loss", [15, 65, 50], 0, 2, None),
    ("recovery", [15, 65, 50], 0, None, "sink-2"),
)


def command(*argv):
    subprocess.run(argv, check=True)


def evaluate_phases(cfg, result):
    stream = events(cfg)
    step_rtt = {}
    with result.open("w") as log:
        for name, forward, reverse, drop, expected in PHASES:
            for i, delay in enumerate(forward, 1):
                args = ["tc", "qdisc", "replace", "dev", f"d{i}", "root", "netem", "delay", f"{delay}ms"]
                if drop == i:
                    args += ["loss", "100%"]
                command(*args)
            # XDP_TX can bypass the sink's qdisc. Shape on an independent bridge.
            for i in range(1, 4):
                command("ip", "netns", "exec", cfg["bridge_ns"], "tc", "qdisc", "replace", "dev", f"up{i}",
                        "root", "netem", "delay", f"{reverse}ms")
            e = next(stream)
            log.write(json.dumps(dict(phase=name, **e))+"\n")
            log.flush()
            for i, delay in enumerate(forward, 1):
                rows = [r for r in e["samples"] if r["sink"] == f"sink-{i}"]
                if drop == i:
                    if any(r["status"] != "missing" for r in rows):
                        raise RuntimeError(f"{name}: expected loss on sink-{i}")
                else:
                    if any(r["status"] != "ok" for r in rows):
                        raise RuntimeError(f"{name}: incomplete measurements on sink-{i}")
                    mid = statistics.median(r["forward_mid_ms"] for r in rows)
                    if abs(mid - delay) > 5:
                        raise RuntimeError(f"{name}: sink-{i} median {mid:.2f}, expected {delay} +/-5 ms")
                    rtt = statistics.median((r["reply_router_ns"]-r["tx_router_ns"])/1e6 for r in rows)
                    if name == "step":
                        step_rtt[i] = rtt
                    if name == "return-delay" and abs(rtt-step_rtt[i]-30) > 5:
                        raise RuntimeError(f"{name}: injected return delay missing on sink-{i}")
            v = e["forecast"]
            if expected is None and v is not None:
                raise RuntimeError("Published despite a missing sink")
            if expected and (not v or v["reference"] != expected):
                raise RuntimeError(f"{name}: expected reference {expected}")
            print(f"PASS {name}", flush=True)


def main():
    token = secrets.token_hex(16)
    result = Path("results")/("pico-netns-"+token[:12]+".jsonl")
    result.parent.mkdir(exist_ok=True)
    router = "pr-"+token[:10]
    bridge = "pb-"+token[:10]
    sinks = ["ps%d-%s" % (i,token[:10]) for i in range(1,4)]
    cfg = dict(session=token, rounds=20, bursts=len(PHASES), hz=100, max_age_ms=2000,
               paths={}, bridge_ns=bridge)
    with contextlib.ExitStack() as stack:
        for ns in [router, bridge, *sinks]:
            command("ip","netns","add",ns)
            stack.callback(command,"ip","netns","del",ns)
            command("ip","-n",ns,"link","set","lo","up")
        for i, ns in enumerate(sinks, 1):
            for kind, prefix in [("data","198.18"),("clock","198.19")]:
                dev = kind[0]+str(i)
                if kind == "data":
                    command("ip","-n",bridge,"link","add",f"br{i}","type","bridge")
                    command("ip","-n",bridge,"link","set",f"br{i}","up")
                    for owner,nic,port in [(router,dev,f"up{i}"),(ns,kind,f"down{i}")]:
                        command("ip","link","add","name",nic,"netns",owner,"type","veth","peer",
                                "name",port,"netns",bridge)
                        command("ip","-n",bridge,"link","set",port,"master",f"br{i}")
                        command("ip","-n",bridge,"link","set",port,"up")
                else:
                    command("ip","link","add","name",dev,"netns",router,"type","veth","peer",
                            "name",kind,"netns",ns)
                for owner, nic, last in ((router,dev,1),(ns,kind,2)):
                    command("ip","-n",owner,"addr","add",f"{prefix}.{i}.{last}/30","dev",nic)
                    command("ip","-n",owner,"link","set",nic,"up")
            settings = dict(session=token, mode="generic", router=f"198.18.{i}.1",
                            sink=f"198.18.{i}.2", management=f"198.19.{i}.2")
            # Resolve ARP before the scored trials.
            command("ip","netns","exec",router,"ping","-q","-c","1",settings["sink"])
            cmd = ["ip","netns","exec",ns,sys.executable,"-u",str(BASE/"stub.py")]
            ready = stack.enter_context(running_stub(cmd,settings,result.with_suffix(f".sink{i}.log")))
            cfg["paths"][f"sink-{i}"] = dict(router=settings["router"],sink=settings["sink"],**ready)
        cmd = ["ip","netns","exec",router,sys.executable,str(Path(__file__).resolve()),"--worker",str(result.resolve())]
        subprocess.run(cmd, input=json.dumps(cfg), text=True, check=True, timeout=180)
    print("Results:", result.resolve())


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--worker", type=Path)
    args = ap.parse_args()
    if args.worker:
        evaluate_phases(json.load(sys.stdin), args.worker)
    else:
        main()
