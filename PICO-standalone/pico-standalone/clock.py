"""Four-timestamp UDP clock samples on the Emulab management network."""
import json
import os
import select
import socket
import struct
import sys
import time


def serve():
    host = os.environ["SSH_CONNECTION"].split()[2]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((host, 0))
        print(host, sock.getsockname()[1], flush=True)
        while True:
            ready, _, _ = select.select([sock, sys.stdin], [], [], 600)
            if sys.stdin in ready or not ready:
                return
            data, peer = sock.recvfrom(32)
            t2 = time.time_ns()
            if len(data) == 24 and data[:16] == token:
                sock.sendto(data + struct.pack("!QQ", t2, time.time_ns()), peer)


def sample():
    host, port = sys.argv[3:5]
    rows = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((os.environ["SSH_CONNECTION"].split()[2], 0))
        sock.connect((host, int(port)))
        sock.settimeout(0.12)
        for _ in range(24):
            t1 = time.time_ns()
            query = token + struct.pack("!Q", t1)
            sock.send(query)
            try:
                data = sock.recv(64)
                t4 = time.time_ns()
            except socket.timeout:
                continue
            if len(data) == 40 and data[:24] == query:
                t2, t3 = struct.unpack("!QQ", data[24:])
                if 0 <= t3 - t2 <= t4 - t1:
                    rows.append((t1, t2, t3, t4))
            time.sleep(0.005)
    print(json.dumps(rows))


if __name__ == "__main__":
    token = bytes.fromhex(sys.argv[2])
    if sys.argv[1] == "serve":
        serve()
    else:
        sample()
