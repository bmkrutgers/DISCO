"""Start two temporary sink stubs over SSH and run a PICO beacon smoke test."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import select
import shlex
import statistics
import subprocess
import time
import xml.etree.ElementTree as ET

BASE = Path(__file__).resolve().parent
ROLES = ("router-2", "sink-1", "sink-2")


def inventory(path):
    result = {}
    for node in ET.parse(path).getroot().findall("{*}node"):
        role = node.get("client_id")
        if role not in ROLES:
            continue
        entries = {(l.get("hostname"), int(l.get("port", "22")))
                   for l in node.findall("{*}services/{*}login") if l.get("hostname")}
        if role in result or len(entries) != 1:
            raise ValueError(f"Ambiguous SSH information for {role}")
        result[role] = entries.pop()
    if set(result) != set(ROLES) or len(set(result.values())) != 3:
        raise ValueError("Use the allocation manifest with SSH logins for router-2, sink-1 and sink-2")
    return result


def ssh(nodes, user, role, command):
    host, port = nodes[role]
    args = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
            "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2", "-p", str(port)]
    key = os.environ.get("PICO_SSH_KEY") or os.environ.get("DISCO_SSH_KEY")
    if key:
        args.extend(["-i", key, "-o", "IdentitiesOnly=yes"])
    mux = os.environ.get("DISCO_CAMPAIGN_SSH_DIR")
    if mux:
        args.extend(["-S", str(Path(mux) / "%C"), "-o", "ControlMaster=auto",
                     "-o", "ControlPersist=600", "-o", "Compression=yes"])
    return args + [f"{user}@{host}", command]


INSTALL = """set -eu
kernel=$(uname -r)
headers=/lib/modules/$kernel/build/Makefile
check_bcc() { /usr/bin/python3 -c 'from bcc import BPF'; }
check_libbpf() { /usr/bin/python3 -c 'import ctypes, ctypes.util; ctypes.CDLL(ctypes.util.find_library("bpf") or "libbpf.so.0").bpf_link_create'; }
echo "Checking XDP dependencies on $(hostname) for kernel $kernel"
set --
if ! check_bcc; then set -- "$@" python3-bpfcc; fi
if ! check_libbpf; then set -- "$@" libbpf0; fi
if [ ! -f "$headers" ]; then set -- "$@" "linux-headers-$kernel"; fi
if [ "$#" -eq 0 ]; then echo "Dependencies already available"; exit 0; fi

fetch() {
    fetch_limit=$1
    shift
    sudo -n timeout "$fetch_limit" apt-get -o Acquire::Retries=0 -o Acquire::http::Timeout=20 -o Acquire::https::Timeout=20 -o DPkg::Lock::Timeout=30 "$@"
}
echo "Fetching $* using existing package lists"
if ! fetch 180 -y --download-only install "$@"; then
    echo "Initial download failed. Refreshing package lists once."
    fetch 90 update
    echo "Retrying download of $*"
    fetch 180 -y --download-only install "$@"
fi
echo "Installing downloaded packages: $*"
sudo -n env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=30 -y --no-download install "$@"
check_bcc
check_libbpf
test -f "$headers"
echo "XDP dependencies ready"
"""


def install_dependencies(nodes, user, role, out):
    host = nodes[role][0]
    path = out / (role + "-install.log")
    print(f"{role} ({host}): checking dependencies. Log: {path}", flush=True)
    with path.open("w") as log:
        try:
            subprocess.run(ssh(nodes, user, role, INSTALL), stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=900)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            log.flush()
            tail = "\n".join(path.read_text(errors="replace").splitlines()[-15:])
            raise RuntimeError(f"{role} ({host}): dependency setup failed. See {path}\n{tail}") from exc


@contextlib.contextmanager
def running_stub(cmd, cfg, log):
    with log.open("w") as errors, subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                    stderr=errors, text=True) as p:
        try:
            p.stdin.write(json.dumps(cfg)+"\n")
            p.stdin.flush()
            if not select.select([p.stdout], [], [], 75)[0]:
                raise RuntimeError(f"Stub startup timed out. See {log}")
            line = p.stdout.readline()
            if not line:
                tail = log.read_text(errors="replace").splitlines()[-4:]
                raise RuntimeError(f"Stub could not attach. {log}\n" + "\n".join(tail))
            ready = json.loads(line)
            if not ready.get("ready"):
                raise RuntimeError(f"Unexpected startup reply: {ready}")
            yield ready
        finally:
            p.stdin.close()
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


def run(args):
    nodes = inventory(args.manifest)
    token = secrets.token_hex(16)
    out = args.output or Path("results") / (time.strftime("beacons-%Y%m%d-%H%M%S-") + token[:6])
    out.mkdir(parents=True, exist_ok=False)
    print("Results:", out.resolve(), flush=True)
    code = (BASE/"stub.py").read_text()
    source = (BASE/"beacon.h").read_text() + "\n" + (BASE/"ingress.c").read_text()
    launcher = "set -- $SSH_CONNECTION; exec sudo -n /usr/bin/python3 -u -c " + shlex.quote(code) + ' "$3" ' + shlex.quote(source)
    paths = {}
    with contextlib.ExitStack() as stack:
        for b in (1, 2):
            role = f"sink-{b}"
            if args.install:
                install_dependencies(nodes, args.user, role, out)
            cfg = dict(session=token, mode=args.mode, router=f"10.237.{b}.1", sink=f"10.237.{b}.2")
            ready = stack.enter_context(running_stub(ssh(nodes, args.user, role, launcher), cfg, out/(role+".log")))
            paths[role] = dict(router=cfg["router"], sink=cfg["sink"], **ready)
            print(f"{role}: {ready['mode']} XDP ready on {ready['interface']}", flush=True)
        router = "/usr/bin/python3 -u -c " + shlex.quote((BASE/"router.py").read_text())
        cfg = dict(session=token, paths=paths, rounds=args.rounds, hz=args.hz)
        result = subprocess.run(ssh(nodes, args.user, "router-2", router), input=json.dumps(cfg),
                                capture_output=True, text=True, timeout=45+args.rounds/args.hz*2)
        (out/"router.log").write_text(result.stderr)
        if result.returncode:
            raise RuntimeError(f"Router failed. See {out/'router.log'}")
        report = json.loads(result.stdout)
    report.update(mode=args.mode, paths=paths, hz=args.hz, rounds=args.rounds)
    (out/"beacons.json").write_text(json.dumps(report, indent=2)+"\n")
    ok = True
    for name in paths:
        rows = [r for r in report["samples"] if r["sink"] == name]
        good = [r for r in rows if r["status"] == "ok"]
        print(f"{name}: {len(good)}/{len(rows)} usable one-way samples", end="")
        if good:
            med = statistics.median(r["forward_mid_ms"] for r in good)
            width = max(r["forward_high_ms"]-r["forward_low_ms"] for r in good)
            print(f", median {med:.3f} ms, max interval width {width:.3f} ms", end="")
        print()
        ok &= len(good) == len(rows)
    if not ok:
        raise SystemExit("Incomplete measurements. Inspect beacons.json before using the values.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--manifest", type=Path, required=True)
    p.add_argument("--user", required=True)
    p.add_argument("--install", action="store_true", help="install Ubuntu 22.04 sink dependencies")
    p.add_argument("--mode", choices=("native", "generic"), default="generic")
    p.add_argument("--rounds", type=int, default=200)
    p.add_argument("--hz", type=int, default=100)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    if not 1 <= args.rounds <= 10000 or not 1 <= args.hz <= 1000:
        p.error("Use 1..10000 rounds and 1..1000 Hz")
    run(args)
