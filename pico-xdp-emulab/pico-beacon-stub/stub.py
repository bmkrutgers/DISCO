"""Load the PICO XDP stub and answer separate management-clock requests."""
import ctypes as ct
import ctypes.util
import ipaddress
import json
import os
import select
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

CAL = struct.Struct("!16sIQ")
CAL_REPLY = struct.Struct("!16sIQQQ")


def interface_for(addr):
    rows = json.loads(subprocess.check_output(["ip", "-j", "-4", "address", "show"]))
    found = [r["ifname"] for r in rows if any(a["local"] == addr for a in r["addr_info"])]
    if len(found) != 1:
        raise ValueError(f"Expected one local interface for {addr}, found {found}")
    return found[0]


def configuration(router, sink, session):
    if len(session) != 16:
        raise ValueError("Expected a 16-byte session")
    fields = {"ROUTER_BYTES": ipaddress.IPv4Address(router).packed,
              "SINK_BYTES": ipaddress.IPv4Address(sink).packed, "SESSION_BYTES": session}
    return "".join("#define " + name + " {" + ",".join(map(str, data)) + "}\n"
                   for name, data in fields.items())


def attach(prog_fd, dev, mode):
    # libbpf's extensible options accept a prefix with zero-filled trailing fields.
    class Opts(ct.Structure):
        _fields_ = [("sz", ct.c_size_t), ("flags", ct.c_uint32)]
    lib = ct.CDLL(ctypes.util.find_library("bpf") or "libbpf.so.0", use_errno=True)
    fn = lib.bpf_link_create
    fn.argtypes = [ct.c_int, ct.c_int, ct.c_int, ct.POINTER(Opts)]
    fn.restype = ct.c_int
    opts = Opts(ct.sizeof(Opts), {"generic": 2, "native": 4}[mode])
    fd = fn(prog_fd, socket.if_nametoindex(dev), 37, ct.byref(opts))  # BPF_XDP
    if fd < 0:
        error = ct.get_errno() or -fd
        raise OSError(error, f"XDP link on {dev} ({mode}): {os.strerror(error)}")
    return fd


def attach_program(cfg, source, token, dev):
    from bcc import BPF
    program = configuration(cfg["router"], cfg["sink"], token)
    program += source
    bpf = BPF(text=program)
    func = bpf.load_func("pico_ingress", BPF.XDP)
    return attach(func.fd, dev, cfg["mode"])


def serve(cfg, source):
    token = bytes.fromhex(cfg["session"])
    dev = interface_for(cfg["sink"])
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind((cfg["management"], 0))
        fd = None if cfg["mode"] == "clock-only" else attach_program(cfg, source, token, dev)
        try:
            print(json.dumps(dict(ready=True, interface=dev, mode=cfg["mode"],
                                  control=control.getsockname())), flush=True)
            while True:
                ready, _, _ = select.select([control, sys.stdin], [], [])
                if sys.stdin in ready:
                    return
                data, peer = control.recvfrom(128)
                rx = time.monotonic_ns()
                if len(data) == CAL.size and data[:16] == token:
                    _, seq, tx = CAL.unpack(data)
                    control.sendto(CAL_REPLY.pack(token, seq, tx, rx, time.monotonic_ns()), peer)
        finally:
            if fd is not None:
                os.close(fd)  # releases only this XDP link, including after SSH EOF


if __name__ == "__main__":
    cfg = json.loads(sys.stdin.readline())
    if len(sys.argv) == 3:
        cfg["management"] = sys.argv[1]
        source = sys.argv[2]
    else:
        directory = Path(__file__).resolve().parent
        source = (directory/"beacon.h").read_text()+"\n"+(directory/"ingress.c").read_text()
    serve(cfg, source)
