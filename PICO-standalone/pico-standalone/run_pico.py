"""Run the standalone five-node trusted PICO experiment from an Ubuntu VM."""
import argparse
import json
import os
import secrets
import selectors
import shlex
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path


BASE = Path(__file__).resolve().parent


def command(inventory, role, module, *args):
    host, port = inventory["nodes"][role]
    user = os.environ.get("PICO_USER", inventory["user"])
    cmd = ["ssh", "-T", "-p", str(port), "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
           "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"]
    key = os.environ.get("PICO_SSH_KEY") or os.environ.get("DISCO_SSH_KEY")
    if key:
        cmd.extend(["-i", key, "-o", "IdentitiesOnly=yes"])
    source = (BASE / module).read_text()
    return cmd + [f"{user}@{host}", shlex.join(["python3", "-u", "-c", source, *args])]


@contextmanager
def process(cmd, logfile):
    with logfile.open("w") as log, subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=log, bufsize=0) as proc:
        try:
            yield proc
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            if proc.returncode:
                raise RuntimeError(f"Remote process failed. See {logfile}")


def read_line(proc, seconds, label):
    # stdout is unbuffered so select also works when several rounds arrive together.
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ)
        if not selector.select(seconds):
            raise RuntimeError(f"Timed out waiting for {label}")
    line = proc.stdout.readline().decode().strip()
    if not line:
        raise RuntimeError(f"Missing output from {label}")
    return line


def calibrate(inv, token, server, folder, phase):
    def sample(role):
        cmd = command(inv, role, "clock.py", "sample", token, *server)
        run = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        if run.returncode:
            raise RuntimeError(f"{role} clock sampling: {run.stderr.strip()}")
        return json.loads(run.stdout)

    roles = ["router-2", *inv["paths"]]
    with ThreadPoolExecutor(max_workers=len(roles)) as pool:
        rows = dict(zip(roles, pool.map(sample, roles)))
    (folder / f"clock-{phase}.json").write_text(json.dumps(rows) + "\n")
    offsets = {}
    for role, samples in rows.items():
        if not samples:
            raise RuntimeError(f"No {phase} management-clock replies from {role}")
        a, b, c, d = min(samples, key=lambda r: (r[3]-r[0])-(r[2]-r[1]))
        offsets[role] = [(a+d)//2, c-d, b-a]
    return offsets


def run(inv, rounds, folder, token):
    paths = inv["paths"]
    if not paths:
        raise ValueError("Inventory requires at least one sink")
    (folder / "inventory.json").write_text(json.dumps(inv, indent=2))
    with ExitStack() as stack:
        clock = stack.enter_context(process(command(inv, "source", "clock.py", "serve", token),
                                            folder / "clock-server.log"))
        server = read_line(clock, 20, "clock service").split()
        for sink, path in paths.items():
            cmd = command(inv, sink, "pico.py", "receive", token, path["sink_ip"], path["router_ip"])
            proc = stack.enter_context(process(cmd, folder / f"{sink}.log"))
            if read_line(proc, 20, sink) != "READY":
                raise RuntimeError(f"{sink} failed to start")
        before = calibrate(inv, token, server, folder, "before")
        cmd = command(inv, "router-2", "pico.py", "probe", token, str(rounds))
        completed = 0
        first_rejection = None
        with process(cmd, folder / "router.log") as router, (folder / "observations.jsonl").open("w") as records, (folder / "delays.jsonl").open("w") as out:
            router.stdin.write((json.dumps(dict(offsets=before, paths=paths)) + "\n").encode())
            router.stdin.flush()
            for seq in range(1, rounds + 1):
                record = json.loads(read_line(router, 20, f"router round {seq}"))
                if record["seq"] != seq or set(record["samples"]) != set(paths):
                    raise ValueError(f"Inconsistent router record for round {seq}")
                print(json.dumps(record), file=records, flush=True)
                current = record["snapshot"]
                if current:
                    completed += 1
                    print(json.dumps(current), file=out, flush=True)
                elif first_rejection is None:
                    first_rejection = dict(round=seq, decision_ns=record["decision_ns"],
                                           samples=record["samples"])
        after = calibrate(inv, token, server, folder, "after")
    disjoint = [role for role in before if before[role][1] > after[role][2]
                or after[role][1] > before[role][2]]
    report = dict(session=token, rounds=rounds, published=completed, disjoint_clock_intervals=disjoint,
                  before_offsets=before, after_offsets=after, first_rejection=first_rejection)
    (folder / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Published {completed}/{rounds} delay vectors. Clock interval shifts: {disjoint}", flush=True)
    if completed != rounds or disjoint:
        if first_rejection:
            print("First rejected round:", json.dumps(first_rejection), flush=True)
        raise SystemExit("Review incomplete rounds or clock-offset shifts before using these measurements.")


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--inventory", type=Path, default=BASE / "emulab.json")
    args.add_argument("--rounds", type=int, choices=range(1, 151), metavar="1..150", default=30)
    args.add_argument("--output", type=Path, help="new results directory")
    opts = args.parse_args()
    token = secrets.token_hex(16)
    folder = opts.output or Path("results") / (time.strftime("%Y%m%d-%H%M%S") + "-" + token[:8])
    folder.mkdir(parents=True, exist_ok=False)
    print(f"PICO results: {folder.resolve()}", flush=True)
    run(json.loads(opts.inventory.read_text()), opts.rounds, folder, token)
