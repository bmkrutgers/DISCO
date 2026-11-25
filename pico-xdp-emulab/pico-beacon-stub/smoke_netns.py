"""Root-only Ubuntu smoke test using two temporary network namespaces."""
import contextlib
import json
from pathlib import Path
import secrets
import statistics
import subprocess

from run_stub import running_stub

BASE = Path(__file__).resolve().parent


def call(*args):
    subprocess.run(args, check=True)


def main():
    key = secrets.token_hex(16)
    r, s = "pico-r-"+key[:6], "pico-s-"+key[:6]
    folder = Path("results")/("netns-"+key[:8])
    folder.mkdir(parents=True)
    print("Results:", folder.resolve(), flush=True)
    with contextlib.ExitStack() as stack:
        for ns in (r,s):
            call("ip","netns","add",ns)
            stack.callback(call,"ip","netns","del",ns)
            call("ip","-n",ns,"link","set","lo","up")
        for name, net in [("data","198.18.0"),("clock","198.18.1")]:
            call("ip","link","add","name",name+"r","netns",r,"type","veth","peer","name",name+"s","netns",s)
            for ns,dev,last in [(r,name+"r",1),(s,name+"s",2)]:
                call("ip","-n",ns,"addr","add",f"{net}.{last}/30","dev",dev)
                call("ip","-n",ns,"link","set",dev,"up")
        cfg = dict(session=key,mode="generic",router="198.18.0.1",sink="198.18.0.2",management="198.18.1.2")
        stub = ["ip","netns","exec",s,"/usr/bin/python3","-u",str(BASE/"stub.py")]
        ready = stack.enter_context(running_stub(stub,cfg,folder/"stub.log"))
        args = dict(session=key,hz=100,rounds=40,paths={"sink":dict(**cfg,control=ready["control"])})
        medians = []
        for phase in ("baseline","plus20"):
            if phase == "plus20":
                call("ip","netns","exec",r,"tc","qdisc","add","dev","datar","root","netem","delay","20ms")
            p = subprocess.run(["ip","netns","exec",r,"/usr/bin/python3",str(BASE/"router.py")],
                               input=json.dumps(args),capture_output=True,text=True,timeout=30)
            if p.returncode:
                raise RuntimeError(p.stderr)
            (folder/(phase+".json")).write_text(p.stdout)
            rows = json.loads(p.stdout)["samples"]
            if len(rows) != args["rounds"] or any(row["status"]!="ok" for row in rows):
                raise RuntimeError(f"{phase}: missing replies or invalid clocks; inspect {folder}")
            medians.append(statistics.median(row["forward_mid_ms"] for row in rows))
        delta = medians[1]-medians[0]
        print(f"One-way medians {medians[0]:.3f} ms and {medians[1]:.3f} ms. Change {delta:+.3f} ms.")
        if abs(delta-20)>5:
            raise SystemExit("FAIL: median change outside the 15..25 ms smoke-test window")
        print("PASS: kernel feedback followed the added forward delay")


if __name__ == "__main__":
    main()
