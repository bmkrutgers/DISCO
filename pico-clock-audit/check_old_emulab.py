import ipaddress
import json
import os
import subprocess
import sys

HOSTS = {
    "router-2": ("pc554", 28642),
    "source":   ("pc427", 22),
    "sink-1":   ("pc506", 22),
    "sink-2":   ("pc434", 22),
    "sink-3":   ("pc417", 22),
}

def remote(role, command, script=None):
    host, port = HOSTS[role]
    key = ["-i", os.environ["PICO_SSH_KEY"]] if os.getenv("PICO_SSH_KEY") else []
    result = subprocess.run(
        ["ssh", *key, "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
         "-p", str(port), "bmkiitm@" + host + ".emulab.net", command],
        input=script or "", text=True, stdout=subprocess.PIPE, timeout=40,
    )
    result.check_returncode()
    return result.stdout.strip()

# Runs on each host. Exclude the interface used to reach the SSH controller.
INVENTORY = r"""
import json, os, socket, subprocess

def run(*args):
    return subprocess.check_output(args, text=True)

peer = os.environ["SSH_CONNECTION"].split()[0]
management = json.loads(run("ip", "-j", "route", "get", peer))[0]["dev"]
rows = json.loads(run("ip", "-j", "-4", "addr", "show", "up"))
data = [
    (row["ifname"], addr["local"] + "/" + str(addr["prefixlen"]))
    for row in rows if row["ifname"] not in (management, "lo")
    for addr in row.get("addr_info", []) if addr["scope"] == "global"
]

try:
    peers = run("timeout", "5", "ntpq", "-pn")
    ntp = next((line for line in peers.splitlines() if line.startswith("*")),
               "no selected ntpd peer")
except (OSError, subprocess.SubprocessError):
    ntp = "ntpq unavailable or query failed"

print(json.dumps([socket.gethostname(), data, ntp]))
"""

# Runs on router-2. Bind the query to the router's experiment IP for this sink.
NTP_PROBE = r"""
import socket, struct, sys, time

local, dest = sys.argv[1:]
scale = 1 << 32

def stamp():
    sec, ns = divmod(time.time_ns(), 10**9)
    return (sec + 2208988800) * scale + ns * scale // 10**9

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.settimeout(2)
    sock.bind((local, 0))
    sock.connect((dest, 123))
    packet = bytearray(48)
    packet[0] = 0x23
    t1 = stamp()
    struct.pack_into("!Q", packet, 40, t1)
    sock.send(packet)
    try:
        reply = sock.recv(512)
    except OSError as exc:
        sys.exit("NTP query to %s failed: %s" % (dest, exc))
    t4 = stamp()

if len(reply) < 48 or (reply[0] & 7) != 4:
    sys.exit("Invalid NTP server reply")
origin, t2, t3 = struct.unpack_from("!QQQ", reply, 24)
if origin != t1 or reply[0] >> 6 == 3 or not 1 <= reply[1] <= 15:
    sys.exit("Unmatched, refused, or unsynchronized NTP reply")

low, high = t3 - t4, t2 - t1
if not t2 or not t3 or t3 < t2 or t4 < t1 or low > high:
    sys.exit("Inconsistent NTP timestamps")

print("Sink minus router: low=%.3f ms  mid=%.3f ms  high=%.3f ms" %
      (low * 1000 / scale, (low + high) * 500 / scale, high * 1000 / scale))
"""

def main():
    interfaces = {}
    for role in HOSTS:
        name, rows, ntp = json.loads(remote(role, "python3 -", INVENTORY))
        if name.split(".")[0] != role:
            sys.exit("Wrong SSH endpoint for %s: reached %s" % (role, name))
        interfaces[role] = [(nic, ipaddress.ip_interface(addr)) for nic, addr in rows]
        print(role, name, rows, "\n  NTP:", ntp, flush=True)

    failed = False
    for sink in ("sink-1", "sink-2", "sink-3"):
        matches = [
            (nic, router_ip.ip, sink_ip.ip)
            for nic, router_ip in interfaces["router-2"]
            for _, sink_ip in interfaces[sink]
            if router_ip.ip != sink_ip.ip
            and router_ip.ip in sink_ip.network
            and sink_ip.ip in router_ip.network
        ]
        if len(matches) != 1:
            print(sink, "CHECK: expected one shared experiment subnet; found", matches)
            failed = True
            continue

        nic, local, dest = matches[0]
        print("\n%s: router %s (%s) -> %s" % (sink, local, nic, dest), flush=True)
        try:
            route = json.loads(remote(
                "router-2", "ip -j -4 route get %s from %s" % (dest, local)
            ))[0]
            if route.get("dev") != nic or route.get("gateway"):
                raise ValueError("unexpected route: %s" % route)

            print(remote("router-2", "ping -n -I %s -c 3 -W 2 %s" % (local, dest)))
            print(remote("router-2", "python3 - %s %s" % (local, dest), NTP_PROBE))
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            print(sink, "CHECK:", exc)
            failed = True
    return int(failed)

if __name__ == "__main__":
    sys.exit(main())
