"""Change a single existing DISCO netem branch between two PICO bursts."""
import contextlib
import ipaddress
import json
import re
import signal
import subprocess
import time


def command(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=8).stdout.strip()


def netem(dev, expected_ms):
    state = command("tc", "qdisc", "show", "dev", dev)
    pattern = (r"qdisc netem (20:) root (?:refcnt \d+ )?limit (\d+) "
               r"delay ([\d.]+)(ms|us|s)")
    match = re.fullmatch(pattern, state)
    if not match:
        raise RuntimeError(f"{dev}: expected a single delay-only DISCO netem queue, found {state}")
    delay = float(match[3]) * {"ms": 1, "us": .001, "s": 1000}[match[4]]
    if abs(delay - expected_ms) > .001:
        raise RuntimeError(f"{dev}: expected {expected_ms} ms, found {state}")
    return state, match[2]


@contextlib.contextmanager
def invert(paths, *, wait_for_trigger=None):
    path = paths["sink-1"]
    entries = json.loads(command("ip", "-j", "-4", "addr", "show", "to",
                                 str(ipaddress.IPv4Address(path["router"])) + "/32"))
    if len(entries) != 1:
        raise RuntimeError("Cannot identify sink-1 egress interface")
    dev = entries[0]["ifname"]
    route = json.loads(command("ip", "-j", "-4", "route", "get", path["sink"],
                               "from", path["router"]))
    if len(route) != 1 or route[0]["dev"] != dev:
        raise RuntimeError("Sink-1 route does not use its dedicated experiment interface")
    old, limit = netem(dev, 15)
    def change(ms):
        command("sudo", "-n", "tc", "qdisc", "change", "dev", dev, "root", "handle",
                "20:", "netem", "limit", limit, "delay", f"{ms}ms")
    def interrupt(signum, frame):
        raise InterruptedError(f"router worker received signal {signum}")
    if wait_for_trigger is not None:
        wait_for_trigger()
    handlers = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGHUP)}
    try:
        start = time.monotonic_ns()
        change(65)
        end = time.monotonic_ns()
        new, _ = netem(dev, 65)
        yield dict(interface=dev, before=old, after=new, start_ns=start, end_ns=end)
    finally:
        try:
            change(15)
            restored, _ = netem(dev, 15)
            if restored != old:
                raise RuntimeError(f"Restored qdisc differs: {restored}")
        finally:
            for sig, handler in handlers.items():
                signal.signal(sig, handler)


def switch_result(event, marker):
    vector = event["forecast"]
    if not vector or vector["reference"] != "sink-1" or vector["hold_ns"] is None:
        return None
    holds = vector["hold_ns"]
    if set(holds) != {"sink-1", "sink-2", "sink-3"} or not (
            holds["sink-1"] == 0 and holds["sink-2"] > 0 and holds["sink-3"] > 0):
        return None
    rows = [r for r in event["samples"] if r["seq"] == vector["source_seq"] and
            r["status"] == "ok" and r["tx_router_ns"] >= marker["end_ns"]]
    if {r["sink"] for r in rows} != set(holds) or event["published_end_ns"] > vector["expires_router_ns"]:
        return None
    return dict(burst=event["burst"] + 1, source_seq=vector["source_seq"],
                hold_ms={s: ns / 1e6 for s, ns in holds.items()},
                latency_low_ms=(event["published_start_ns"] - marker["end_ns"]) / 1e6,
                latency_high_ms=(event["published_end_ns"] - marker["start_ns"]) / 1e6)
