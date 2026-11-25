"""PICO direct-feedback probe, receiver, and versioned delay-vector publisher."""
import json
import select
import socket
import struct
import sys
import time
from contextlib import ExitStack


QUERY = struct.Struct("!16sI")
REPLY = struct.Struct("!16sIQ")
TIMESPEC = struct.Struct("=qq")
STAMP = 64  # Linux SO_TIMESTAMPNS_NEW
PORT = 49102


def receive(local_ip, router_ip, token):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, STAMP, 1)
        sock.bind((local_ip, PORT))
        print("READY", flush=True)
        while True:
            ready, _, _ = select.select([sys.stdin, sock], [], [], 90)
            if not ready or sys.stdin in ready:
                return
            data, stamps, flags, peer = sock.recvmsg(256, socket.CMSG_SPACE(TIMESPEC.size))
            if len(data) != QUERY.size or peer[0] != router_ip:
                continue
            nonce, seq = QUERY.unpack(data)
            if nonce != token:
                continue
            for level, kind, value in stamps:
                if level == socket.SOL_SOCKET and kind == STAMP and not flags & socket.MSG_CTRUNC:
                    sec, ns = TIMESPEC.unpack_from(value)
                    sock.sendto(REPLY.pack(token, seq, sec * 10**9 + ns), peer)
                    break
            else:
                raise RuntimeError("Linux kernel RX timestamp missing")


def delay_interval(tx, rx, router_offset, sink_offset):
    # Each offset is [sample epoch, lower, upper] for source time minus host time.
    raw = rx - tx
    return raw + sink_offset[1] - router_offset[2], raw + sink_offset[2] - router_offset[1]


def measure(tx, rx, reported, router_offset, sink_offset):
    clock_low, clock_high = delay_interval(tx, rx, router_offset, sink_offset)
    # A matching echo puts the sink RX between the router's send and reply.
    low = max(clock_low, 0)
    high = min(clock_high, reported - tx)
    return dict(tx_ns=tx, rx_ns=rx, available_ns=reported,
                raw_clock_low_ns=clock_low, raw_clock_high_ns=clock_high,
                low_ns=low, high_ns=high,
                estimate_ns=(low + high) // 2 if low <= high else None,
                status="ok" if low <= high else "clock-error")


def collect(sockets, token, seq, offsets):
    pending = dict(sockets)
    rows = {}
    for sock, sink in sockets.items():
        query = QUERY.pack(token, seq)
        sent = time.time_ns()
        sock.send(query)
        rows[sink] = dict(tx_ns=sent, status="missing")
    deadline = time.monotonic() + 0.40
    while pending:
        wait = deadline - time.monotonic()
        if wait <= 0:
            break
        ready, _, _ = select.select(list(pending), [], [], wait)
        for sock in ready:
            packet = sock.recv(256)
            reported = time.time_ns()
            if len(packet) != REPLY.size:
                continue
            nonce, sequence, rx = REPLY.unpack(packet)
            if nonce != token or sequence != seq:
                continue
            sink = pending.pop(sock)
            rows[sink] = measure(rows[sink]["tx_ns"], rx, reported, offsets["router-2"], offsets[sink])
    return rows


def snapshot(rows, decision, version, session):
    if not rows or any(row["status"] != "ok" or
                       not row["tx_ns"] <= row["available_ns"] <= decision for row in rows.values()):
        return None
    # Trusted direct-only prediction with trend disabled: latest available sample.
    estimates = {sink: row["estimate_ns"] for sink, row in rows.items()}
    return dict(schema="pico.delay.v1", session=session, version=version,
                decision_router_ns=decision, delay_ns=estimates,
                clock_low_ns={sink: row["low_ns"] for sink, row in rows.items()},
                clock_high_ns={sink: row["high_ns"] for sink, row in rows.items()},
                probe_age_ns={sink: decision-row["tx_ns"] for sink, row in rows.items()})


def probe(token, rounds, offsets, paths):
    with ExitStack() as stack:
        sockets = {}
        for sink, path in paths.items():
            sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            sock.bind((path["router_ip"], 0))
            sock.connect((path["sink_ip"], PORT))
            sockets[sock] = sink
        version = 0
        for seq in range(1, rounds + 1):
            start = time.monotonic()
            rows = collect(sockets, token, seq, offsets)
            decision = time.time_ns()
            advice = snapshot(rows, decision, version + 1, token.hex())
            if advice:
                version += 1
            print(json.dumps(dict(seq=seq, decision_ns=decision, samples=rows, snapshot=advice)), flush=True)
            if seq < rounds:
                time.sleep(max(0, 0.2 - (time.monotonic() - start)))


if __name__ == "__main__":
    mode, key, *args = sys.argv[1:]
    if mode == "receive":
        receive(*args, token=bytes.fromhex(key))
    elif mode == "probe":
        config = json.loads(sys.stdin.readline())
        probe(bytes.fromhex(key), int(args[0]), config["offsets"], config["paths"])
