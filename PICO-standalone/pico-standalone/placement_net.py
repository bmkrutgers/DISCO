"""Own the experiment queues until the controller closes stdin (Linux, root)."""
import contextlib
import ipaddress
import json
import re
import socket
import subprocess
import sys


def cmd(*args):
    return subprocess.check_output(args, text=True).strip()


def root_delay(ip):
    devs = json.loads(cmd("ip", "-j", "-4", "addr", "show", "to", ip + "/32"))
    if len(devs) != 1:
        raise ValueError(f"Cannot resolve device for {ip}")
    dev = devs[0]["ifname"]
    current = cmd("tc", "qdisc", "show", "dev", dev)
    roots = [line.strip() for line in current.splitlines() if " root " in line]
    pattern = r"qdisc netem 20: root (?:refcnt \d+ )?limit (\d+) delay ([\d.]+(?:us|ms|s))"
    match = re.fullmatch(pattern, roots[0]) if len(roots) == 1 else None
    if not match:
        raise ValueError(f"Expected a delay-only DISCO experiment queue on {dev}, found {current}")
    return dev, *match.groups()


def change(dev, limit, delay):
    cmd("tc", "qdisc", "change", "dev", dev, "root", "handle", "20:", "netem",
        "limit", limit, "delay", delay)


def router(ips):
    with socket.socket(socket.AF_UNIX) as lock, contextlib.ExitStack() as cleanup:
        lock.bind("\0pico-placement-router")
        queues = [root_delay(ip) for ip in ips]
        for queue in queues:
            cleanup.callback(change, *queue)
        print(json.dumps(queues), flush=True)
        for line in sys.stdin:
            values = json.loads(line)
            if len(values) != len(queues) or any(type(v) != int or not 0 <= v <= 1000 for v in values):
                raise ValueError("Invalid branch delays")
            for (dev, limit, _), delay in zip(queues, values):
                change(dev, limit, f"{delay}ms")
            print("READY", flush=True)


def last_hop(ns, delay, branch):
    # Private /30 on each physical sink. The sink application is inside ns.
    outer, inner = "picoedge0", "picosink0"
    net = ipaddress.ip_network(f"198.18.{branch}.0/30")
    if cmd("ip", "-4", "route", "show", "exact", str(net)):
        raise ValueError(f"Subnet {net} already in use")
    with contextlib.ExitStack() as cleanup:
        cmd("ip", "netns", "add", ns)
        cleanup.callback(cmd, "ip", "netns", "del", ns)
        cmd("ip", "link", "add", outer, "type", "veth", "peer", "name", inner)
        cleanup.callback(cmd, "ip", "link", "del", outer)
        cmd("ip", "link", "set", inner, "netns", ns)
        cmd("ip", "addr", "add", f"{net[1]}/30", "dev", outer)
        cmd("ip", "link", "set", outer, "up")
        cmd("ip", "-n", ns, "addr", "add", f"{net[2]}/30", "dev", inner)
        cmd("ip", "-n", ns, "link", "set", inner, "up")
        cmd("ip", "-n", ns, "link", "set", "lo", "up")
        if delay:
            cmd("tc", "qdisc", "add", "dev", outer, "root", "netem", "delay", f"{delay}ms")
        print("READY", flush=True)
        for line in sys.stdin:
            new_delay = int(line)
            if not 0 <= new_delay <= 1000:
                raise ValueError("Invalid last-hop delay")
            cmd("tc", "qdisc", "replace", "dev", outer, "root", "netem", "delay", f"{new_delay}ms")
            print("READY", flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "router":
        router(sys.argv[2:])
    else:
        last_hop(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
