"""PICO router smoke sender. All times on the wire use CLOCK_MONOTONIC."""
import json
import select
import socket
import struct
import sys
import time
from contextlib import ExitStack

BEACON = struct.Struct("!16sIQ")
CLOCK = struct.Struct("!16sIQQQ")
PORT = 49103


def calibrate(token, peer):
    samples = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(tuple(peer))
        s.settimeout(.15)
        for n in range(16):
            t1 = time.monotonic_ns()
            s.send(BEACON.pack(token, n, t1))
            try:
                data = s.recv(128)
                t4 = time.monotonic_ns()
            except socket.timeout:
                continue
            if len(data) == CLOCK.size:
                key, seq, echoed, t2, t3 = CLOCK.unpack(data)
                if (key, seq, echoed) == (token, n, t1) and 0 <= t3-t2 <= t4-t1:
                    # Sink clock minus router clock, with arbitrary path asymmetry.
                    samples.append(dict(t1=t1, t2=t2, t3=t3, t4=t4, low=t3-t4, high=t2-t1))
    if len(samples) < 3:
        raise RuntimeError(f"Insufficient clock replies from {peer}")
    return min(samples, key=lambda s: s["high"]-s["low"]), samples


def forward_bounds(tx, rx, reply, before, after):
    if max(before["low"], after["low"]) > min(before["high"], after["high"]):
        return None
    # Envelope accommodates drift between bracketing calibrations.
    low = max(0, rx-tx-max(before["high"], after["high"]))
    high = min(reply-tx, rx-tx-min(before["low"], after["low"]))
    return (low, high) if low <= high else None


def capture(paths, token, rounds, hz):
    interval = round(1e9/hz)
    before, after, clocks = {}, {}, {}
    for role, path in paths.items():
        before[role], samples = calibrate(token, path["control"])
        clocks[role] = {"before": samples}
    tx, arrivals = {}, {}
    with ExitStack() as stack:
        socks = {}
        for role, path in paths.items():
            sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            sock.bind((path["router"], 0))
            sock.connect((path["sink"], PORT))
            socks[sock] = role
        next_tx = time.monotonic_ns()
        seq = 0
        while True:
            now = time.monotonic_ns()
            if seq < rounds and now >= next_tx:
                for sock, role in socks.items():
                    beacon = BEACON.pack(token, seq, 0)
                    tx[role, seq] = time.monotonic_ns()
                    try:
                        sock.send(beacon)
                    except ConnectionRefusedError:
                        # A prior probe may have generated an asynchronous ICMP error.
                        continue
                seq += 1
                next_tx = time.monotonic_ns() + interval
                deadline = next_tx + 1000000000
            if seq == rounds and (len(arrivals) == len(tx) or time.monotonic_ns() >= deadline):
                break
            timeout = max(0, (next_tx if seq < rounds else deadline)-time.monotonic_ns())/1e9
            ready, _, _ = select.select(list(socks), [], [], timeout)
            for sock in ready:
                try:
                    data = sock.recv(128)
                except ConnectionRefusedError:
                    continue
                seen = time.monotonic_ns()
                if len(data) != BEACON.size:
                    continue
                key, n, rx = BEACON.unpack(data)
                ident = (socks[sock], n)
                if key == token and rx and ident in tx and ident not in arrivals:
                    arrivals[ident] = (rx, seen)
    for role, path in paths.items():
        after[role], clocks[role]["after"] = calibrate(token, path["control"])
    rows = []
    for (role, n), sent in tx.items():
        row = dict(sink=role, seq=n, tx_router_ns=sent, status="missing")
        if (role, n) in arrivals:
            rx, seen = arrivals[role, n]
            bounds = forward_bounds(sent, rx, seen, before[role], after[role])
            row.update(ingress_sink_ns=rx, reply_router_ns=seen, status="clock-inconsistent")
            if bounds:
                low, high = bounds
                row.update(status="ok", forward_low_ms=low/1e6, forward_high_ms=high/1e6,
                           forward_mid_ms=(low+high)/2e6)
        rows.append(row)
    return dict(clock_samples=clocks, clock_before=before, clock_after=after, samples=rows)


if __name__ == "__main__":
    cfg = json.load(sys.stdin)
    print(json.dumps(capture(cfg["paths"], bytes.fromhex(cfg["session"]), cfg["rounds"], cfg["hz"])))
