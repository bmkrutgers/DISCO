"""Run NTP-based PICO with managed XDP stubs on the allocated Emulab paths."""
import argparse
import contextlib
import ipaddress
import json
import os
from pathlib import Path
import secrets
import shlex
import statistics
import subprocess
import time

from run_stub import BASE, install_dependencies, running_stub, ssh

STANDALONE = BASE.parent / "pico-standalone"

# A private directory on the router keeps concurrent runs and imports isolated.
WORKER = """
import json, sys, tempfile
from pathlib import Path
cfg = json.load(sys.stdin)
with tempfile.TemporaryDirectory(prefix="pico-") as folder:
    for name, code in cfg.pop("modules").items():
        Path(folder, name).write_text(code)
    sys.path.insert(0, folder)
    from service import main
    main(cfg)
"""

def load_inventory(filename):
    data = json.loads(filename.read_text())
    nodes, paths = data["nodes"], data["paths"]
    if not paths or "router-2" in paths:
        raise ValueError("Provide at least one sink and a separate router-2")
    endpoints = set()
    for role in ["router-2", *paths]:
        host, port = nodes[role]
        if not host or not 1 <= int(port) <= 65535 or (host, port) in endpoints:
            raise ValueError(f"Invalid or duplicate SSH endpoint for {role}")
        endpoints.add((host, port))
    pairs = [(str(ipaddress.IPv4Address(p["router_ip"])), str(ipaddress.IPv4Address(p["sink_ip"])))
             for p in paths.values()]
    if any(a == b for a, b in pairs) or len({b for a, b in pairs}) != len(pairs):
        raise ValueError("Router and sink addresses must identify distinct endpoints")
    return data


def preflight(nodes, user, role, addresses, host_aliases=()):
    command = 'set -eu\nhostname -f\nip -j -4 addr show up\nntpq -pn'
    result = subprocess.run(ssh(nodes, user, role, command), capture_output=True, text=True, timeout=20)
    if result.returncode:
        raise RuntimeError(f"{role}: NTP/SSH preflight failed: {result.stderr.strip()}")
    name, addr_json, peers = result.stdout.strip().split("\n", 2)
    local = {a["local"] for row in json.loads(addr_json) for a in row["addr_info"]}
    host, port = nodes[role]
    fqdn = name.strip().lower().rstrip(".")
    allowed = {alias.lower().rstrip(".") for alias in host_aliases}
    if int(port) == 22:
        allowed.add(host.lower().rstrip("."))
    if fqdn.split(".")[0] != role.lower() and fqdn not in allowed:
        raise RuntimeError(f"{role}: SSH to {host}:{port} returned hostname {name}; "
                           f"expected role {role} or an inventory hostname in {sorted(allowed)}")
    missing = set(addresses) - local
    if missing:
        raise RuntimeError(f"{role}: {name} is missing experiment IPs {sorted(missing)}; "
                           f"active IPv4 addresses: {sorted(local)}")
    if not any(line.startswith("*") for line in peers.splitlines()):
        raise RuntimeError(f"{role}: ntpd has no selected peer\n{peers}")
    return dict(host=name, addresses=addresses, ntpq=peers)


def run(args):
    inventory = load_inventory(args.inventory)
    nodes, branches = inventory["nodes"], inventory["paths"]
    if args.inversion and (set(branches) != {"sink-1","sink-2","sink-3"} or args.bursts < 2):
        raise ValueError("Inversion requires all three sinks and at least two bursts")
    user = args.user or inventory["user"]
    session = secrets.token_hex(16)
    out = args.output or Path("results") / (time.strftime("pico-%Y%m%d-%H%M%S-") + session[:8])
    out.mkdir(parents=True, exist_ok=False)
    print("Results:", out.resolve(), flush=True)
    meta = dict(session=session, status="starting", inventory=inventory, ntp={}, mode=args.mode,
                rounds=args.rounds, bursts=args.bursts, hz=args.hz, max_age_ms=args.max_age_ms,
                inversion_requested=args.inversion, continuous_probing=getattr(args,'continuous_probing',False))
    def save():
        tmp = out / "run.tmp"
        tmp.write_text(json.dumps(meta, indent=2))
        tmp.replace(out / "run.json")

    save()
    try:
        for role in ["router-2", *branches]:
            addresses = ([p["router_ip"] for p in branches.values()] if role == "router-2"
                         else [branches[role]["sink_ip"]])
            aliases = inventory.get("host_aliases", {}).get(role, [])
            meta["ntp"][role] = preflight(nodes, user, role, addresses, aliases)
        files = [BASE/"router.py", BASE/"service.py", STANDALONE/"pico.py", STANDALONE/"disco_holds.py"]
        if meta['continuous_probing']:
            files.append(BASE/"continuous.py")
        if args.inversion:
            files.append(BASE/"inversion.py")
        cfg = dict(inversion=args.inversion, session=session, rounds=args.rounds, bursts=args.bursts, hz=args.hz,
                   max_age_ms=args.max_age_ms, feed_dir=args.feed_dir, continuous_probing=meta['continuous_probing'],
                   paths={}, modules={p.name:p.read_text() for p in files})
        code = (BASE/"beacon.h").read_text() + "\n" + (BASE/"ingress.c").read_text()
        launcher = ("set -- $SSH_CONNECTION; exec sudo -n /usr/bin/python3 -u -c "
                    + shlex.quote((BASE/"stub.py").read_text()) + ' "$3" ' + shlex.quote(code))
        with contextlib.ExitStack() as stack:
            for role, path in branches.items():
                if args.install:
                    install_dependencies(nodes, user, role, out)
                settings = dict(session=session, mode=args.mode, router=path["router_ip"], sink=path["sink_ip"])
                ready = stack.enter_context(running_stub(ssh(nodes, user, role, launcher), settings,
                                                         out/(role+".log")))
                cfg["paths"][role] = dict(router=settings["router"], sink=settings["sink"], **ready)
                print(f"{role}: XDP ready on {ready['interface']}", flush=True)
            meta.update(status="measuring", paths=cfg["paths"],
                        router_feed=args.feed_dir.rstrip("/")+"/"+session+"/latest.json")
            print("Live feed on router-2:", meta["router_feed"], flush=True)
            save()
            # Bound the remote process too, including unsuccessful management clock probes.
            seconds = int(30 + args.bursts*(args.rounds/args.hz + 8*len(branches) + 5))
            cmd = f"exec timeout {seconds} python3 -u -c " + shlex.quote(WORKER)
            err = stack.enter_context((out/"router.log").open("w"))
            obs = stack.enter_context((out/"observations.jsonl").open("w"))
            vectors = stack.enter_context((out/"delays.jsonl").open("w"))
            proc = stack.enter_context(subprocess.Popen(ssh(nodes, user, "router-2", cmd),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, text=True))
            try:
                proc.stdin.write(json.dumps(cfg))
                proc.stdin.close()
                counts = {role:0 for role in branches}
                published = scored = received = 0
                for line in proc.stdout:
                    event = json.loads(line)
                    if event["session"] != session or event["burst"] != received:
                        raise RuntimeError("Unexpected router event identity")
                    obs.write(line)
                    obs.flush()
                    received += 1
                    marker = event.get("inversion")
                    if marker and "switch" not in meta:
                        from inversion import switch_result
                        result = switch_result(event, marker)
                        if result:
                            meta.update(switch=result, delay_change=marker)
                            save()
                            print("First new reference and holds:", json.dumps(result), flush=True)
                    for row in event["samples"]:
                        counts[row["sink"]] += int(row["status"] == "ok")
                    scored += event["score"]["scored"]
                    vector = event["forecast"]
                    if vector:
                        published += 1
                        vectors.write(json.dumps(vector) + "\n")
                        vectors.flush()
                    print(f"Burst {received}: reference={vector['reference'] if vector else None}, "
                          f"prior forecast MAE (ms)={event['score']['mae_ms']}",
                          flush=True)
                    for role in branches:
                        valid = [r for r in event["samples"] if r["sink"] == role and r["status"] == "ok"]
                        if valid:
                            median = statistics.median(r["forward_mid_ms"] for r in valid)
                            width = max(r["forward_high_ms"]-r["forward_low_ms"] for r in valid)
                            print(f"  {role}: {len(valid)}/{args.rounds} usable, median {median:.3f} ms, "
                                  f"max interval width {width:.3f} ms", flush=True)
                        else:
                            print(f"  {role}: 0/{args.rounds} usable", flush=True)
                if proc.wait() or received != args.bursts:
                    raise RuntimeError(f"Router ended early. Inspect {out/'router.log'}")
            finally:
                if proc.poll() is None:
                    proc.terminate()
        total = args.rounds * args.bursts
        meta.update(usable=counts, attempted_per_sink=total, published=published, scored=scored)
        expected_scores = (args.bursts-1) * args.rounds * len(branches)
        meta["eligible_after_warmup"] = expected_scores
        meta["status"] = ("complete" if published == received and all(n == total for n in counts.values())
                          else "partial")
        if args.inversion:
            meta["restoration_verified"] = True  # Worker exits successfully only after readback.
            if "switch" not in meta:
                meta["status"] = "no-switch"
        print(meta["status"], counts, "usable out of", total, "per sink")
        return 0 if meta["status"] == "complete" else 2
    except BaseException as exc:
        meta.update(status="interrupted" if isinstance(exc, KeyboardInterrupt) else "failed", error=str(exc))
        raise
    finally:
        save()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, default=STANDALONE/"emulab.json")
    parser.add_argument("--user", default=os.getenv("PICO_USER"))
    parser.add_argument("--mode", choices=["generic", "native"], default="generic")
    parser.add_argument("--inversion", action="store_true", help="Raise sink-1 from 15 to 65 ms halfway through, then restore it")
    parser.add_argument("--install", action="store_true", help="install sink BCC/libbpf dependencies")
    parser.add_argument("--continuous-probing", action="store_true",
                        help="send beacons across report boundaries while clock calibration runs separately")
    parser.add_argument("--bursts", type=int, default=10)
    parser.add_argument("--rounds", type=int, default=100)
    parser.add_argument("--hz", type=int, default=100)
    parser.add_argument("--max-age-ms", type=int, default=1000)
    parser.add_argument("--feed-dir", default="~/pico-runs", help="parent directory on router-2 for live feeds")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not (1 <= args.rounds <= 10000 and 1 <= args.hz <= 1000
            and 1 <= args.bursts <= 10000 and args.max_age_ms > 0):
        parser.error("Use 1..10000 rounds/bursts, 1..1000 Hz, and positive max age")
    raise SystemExit(run(args))
