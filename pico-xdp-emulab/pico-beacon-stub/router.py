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
PICO_SLOT_BASE = 0x50490000


def beacon_sockets(stack, paths):
    socks = {}
    for role, path in paths.items():
        sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        if 'priority_slot' in path:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_PRIORITY, PICO_SLOT_BASE + path['priority_slot'])
        sock.bind((path['router'], 0))
        sock.connect((path['sink'], PORT))
        socks[sock] = role
    return socks


def send_round(socks, token, seq, grouped, request_bytes=28):
    beacon = BEACON.pack(token, seq, 0)[:request_bytes]
    sent = {}
    for sock, role in socks.items():
        stamp = time.monotonic_ns()
        sent[role] = stamp
        try:
            sock.send(beacon)
        except ConnectionRefusedError:
            continue
    # The qdisc cannot release any member before the last socket submits.
    # This is a common source submission timestamp, not a NIC TX timestamp.
    return dict.fromkeys(sent, stamp) if grouped else sent


def calibrate(token, peer, *, required=True):
    samples = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(tuple(peer))
        s.settimeout(.15)
        for n in range(16):
            t1 = time.monotonic_ns()
            try:
                s.send(BEACON.pack(token, n, t1))
                data = s.recv(128)
                t4 = time.monotonic_ns()
            except (socket.timeout, ConnectionRefusedError):
                continue
            if len(data) == CLOCK.size:
                key, seq, echoed, t2, t3 = CLOCK.unpack(data)
                if (key, seq, echoed) == (token, n, t1) and 0 <= t3-t2 <= t4-t1:
                    # Sink clock minus router clock, with arbitrary path asymmetry.
                    samples.append(dict(t1=t1, t2=t2, t3=t3, t4=t4, low=t3-t4, high=t2-t1))
    if len(samples) < 3:
        if not required:
            return None, samples
        raise RuntimeError(f"Insufficient clock replies from {peer}")
    return min(samples, key=lambda s: s["high"]-s["low"]), samples


def forward_bounds(tx, rx, reply, before, after):
    if max(before["low"], after["low"]) > min(before["high"], after["high"]):
        return None
    # Envelope accommodates drift between bracketing calibrations.
    low = max(0, rx-tx-max(before["high"], after["high"]))
    high = min(reply-tx, rx-tx-min(before["low"], after["low"]))
    return (low, high) if low <= high else None


def capture(paths, token, rounds, hz, *, first_seq=0, on_reply=None, request_bytes=28):
    interval = round(1e9/hz)
    before, after, clocks = {}, {}, {}
    for role, path in paths.items():
        before[role], samples = calibrate(token, path["control"], required=False)
        clocks[role] = {"before": samples}
    tx, arrivals = {}, {}
    with ExitStack() as stack:
        socks = beacon_sockets(stack, paths)
        grouped = all('priority_slot' in path for path in paths.values())
        next_tx = time.monotonic_ns()
        seq = first_seq
        stop_seq = first_seq + rounds
        while True:
            now = time.monotonic_ns()
            if seq < stop_seq and now >= next_tx:
                for role, stamp in send_round(socks, token, seq, grouped, request_bytes).items():
                    tx[role, seq] = stamp
                seq += 1
                next_tx = time.monotonic_ns() + interval
                deadline = next_tx + 1000000000
            if seq == stop_seq and (len(arrivals) == len(tx) or time.monotonic_ns() >= deadline):
                break
            timeout = max(0, (next_tx if seq < stop_seq else deadline)-time.monotonic_ns())/1e9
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
                    if on_reply is not None:
                        role = socks[sock]
                        on_reply(role, n, tx[ident], rx, seen, before[role])
    for role, path in paths.items():
        after[role], clocks[role]["after"] = calibrate(token, path["control"], required=False)
    rows = []
    for (role, n), sent in tx.items():
        row = dict(sink=role, seq=n, tx_router_ns=sent, status="missing")
        if (role, n) in arrivals:
            rx, seen = arrivals[role, n]
            bounds = (forward_bounds(sent, rx, seen, before[role], after[role])
                      if before[role] and after[role] else None)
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
