"""Application traffic, independent observation reports, and a silent scoring sink."""
import json
import os
import select
import socket
import struct
import sys
import time
from contextlib import ExitStack


PORT = 49310
HEADER = struct.Struct("!16sI")
REPORT = struct.Struct("!16sIQ")
STAMP = 64
TIMESPEC = struct.Struct("=qq")


def udp(ip, port, timestamp=False):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if timestamp:
        sock.setsockopt(socket.SOL_SOCKET, STAMP, 1)
    sock.bind((ip, port))
    return sock


def stamped(sock):
    data, extra, flags, peer = sock.recvmsg(2048, socket.CMSG_SPACE(TIMESPEC.size))
    for level, kind, raw in extra:
        if level == socket.SOL_SOCKET and kind == STAMP and not flags & socket.MSG_CTRUNC:
            sec, ns = TIMESPEC.unpack_from(raw)
            return data, peer, sec * 10**9 + ns
    raise ValueError("Missing kernel RX timestamp")


def source(key, count, src, dest, pause_after=None):
    with udp(src, 0) as sock:
        for seq in range(count + 1):
            if pause_after is not None and seq == int(pause_after) + 1:
                if sys.stdin.readline().strip() != "CONTINUE":
                    raise RuntimeError("Source stopped at phase boundary")
            sock.sendto(HEADER.pack(key, seq) + os.urandom(492), (dest, PORT))
            time.sleep(0.20)


def observer(key, ip, router_ip, endpoint):
    with udp(ip, PORT, True) as sock, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as onward:
        print("READY", flush=True)
        while True:
            ready, _, _ = select.select([sock, sys.stdin], [], [], 180)
            if not ready or sys.stdin in ready:
                return
            data, peer, arrival = stamped(sock)
            if len(data) < HEADER.size or data[:16] != key or peer[0] != router_ip:
                continue
            onward.sendto(data, (endpoint, PORT))
            sock.sendto(data[:HEADER.size] + struct.pack("!Q", arrival), peer)


def sink(key, ip):
    arrivals = {}
    with udp(ip, PORT, True) as sock:
        print("READY", flush=True)
        while True:
            ready, _, _ = select.select([sock, sys.stdin], [], [], 180)
            if sock in ready:
                data, _, arrival = stamped(sock)
                if len(data) >= HEADER.size and data[:16] == key:
                    _, seq = HEADER.unpack_from(data)
                    if seq in arrivals:
                        raise ValueError(f"Duplicate application update {seq}")
                    arrivals[seq] = arrival
            elif sys.stdin in ready:
                if sys.stdin.readline().strip() == "FETCH":
                    print(json.dumps(arrivals), flush=True)
                return
            else:
                raise TimeoutError("Scoring sink timed out")


def router(key, count, cfg):
    paths, offsets = cfg["paths"], cfg["offsets"]
    prev = None
    with ExitStack() as stack:
        inbox = stack.enter_context(udp(cfg["router_ingress"], PORT))
        inbox.settimeout(75)
        sockets = {}
        for name, path in paths.items():
            sock = stack.enter_context(udp(path["router_ip"], 0))
            sock.connect((path["sink_ip"], PORT))
            sockets[sock] = name
        print("READY", flush=True)
        for seq in range(count + 1):
            data, peer = inbox.recvfrom(2048)
            if peer[0] != cfg["source_ip"] or len(data) < HEADER.size or HEADER.unpack_from(data) != (key, seq):
                raise ValueError(f"Expected application update {seq}")
            decision = time.time_ns()
            forecast = None if prev is None else {
                name: (row["low_ns"] + row["high_ns"]) // 2 for name, row in prev.items()}
            sent = {}
            for sock, name in sockets.items():
                sent[name] = time.time_ns()
                sock.send(data)
            rows = {}
            deadline = time.monotonic() + 0.45
            pending = dict(sockets)
            while pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                ready, _, _ = select.select(list(pending), [], [], remaining)
                for sock in ready:
                    reply = sock.recv(128)
                    available = time.time_ns()
                    if len(reply) != REPORT.size:
                        continue
                    token, idx, rx = REPORT.unpack(reply)
                    if (token, idx) != (key, seq):
                        continue
                    name = pending.pop(sock)
                    tx = sent[name]
                    _, rl, rh = offsets["router-2"]
                    _, ol, oh = offsets[name]
                    low, high = max(0, rx-tx+ol-rh), min(available-tx, rx-tx+oh-rl)
                    rows[name] = dict(observer_rx_ns=rx, available_ns=available, low_ns=low, high_ns=high)
            print(json.dumps(dict(seq=seq, decision_ns=decision, forecast_ns=forecast, tx_ns=sent,
                                  observations=rows)), flush=True)
            if set(rows) != set(paths) or any(r["low_ns"] > r["high_ns"] for r in rows.values()):
                raise ValueError(f"Incomplete or inconsistent observations for update {seq}")
            prev = rows


if __name__ == "__main__":
    role, token, *args = sys.argv[1:]
    key = bytes.fromhex(token)
    if role == "source":
        source(key, int(args[0]), *args[1:])
    elif role == "router":
        router(key, int(args[0]), json.loads(sys.stdin.readline()))
    elif role == "observer":
        observer(key, *args)
    elif role == "sink":
        sink(key, *args)
