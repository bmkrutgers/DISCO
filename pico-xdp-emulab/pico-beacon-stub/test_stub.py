"""Exercise the packet handler itself, plus clock signs, asymmetry and a real UDP exchange."""
import ctypes
import os
import shlex
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from router import BEACON, CLOCK, PORT, capture, forward_bounds
from stub import configuration

BASE = Path(__file__).resolve().parent
TOKEN = bytes(range(16))
ROUTER = "10.237.1.1"
SINK = "10.237.1.2"


def checksum(data):
    total = sum(struct.unpack("!"+"H"*(len(data)//2), data))
    while total >> 16:
        total = (total & 65535) + (total >> 16)
    return (~total) & 65535


def frame(tags=(), token=TOKEN, dst=SINK, port=PORT, fragment=0):
    addresses = socket.inet_aton(ROUTER)+socket.inet_aton(dst)
    ip = struct.pack("!BBHHHBBH", 0x45, 0, 56, 100, fragment, 64, 17, 0)+addresses
    ip = ip[:10]+struct.pack("!H", checksum(ip))+ip[12:]
    ethernet = bytes.fromhex("020000000002020000000001")
    for proto in tags:
        ethernet += struct.pack("!HH", proto, 11)
    udp = struct.pack("!HHHH", 33222, port, 36, 0) + BEACON.pack(token, 33, 0)
    return ethernet+b"\x08\x00"+ip+udp


class PacketTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = Path(cls.tmp.name)
        c = d/"packet.c"
        lib = d/("packet.dll" if os.name == "nt" else "packet.so")
        c.write_text("#ifdef _MSC_VER\n#define __attribute__(x)\n#endif\n" + configuration(ROUTER, SINK, TOKEN)+(BASE/"beacon.h").read_text()+"""
#ifdef _WIN32
__declspec(dllexport)
#endif
int handle(byte *p, int len, nsec t) { return beacon_reply(p,p+len,t); }
#ifdef _WIN32
__declspec(dllexport)
#endif
int compact(byte *p, int len, nsec t) {
    int off = beacon_ip_offset(p,p+len,20);
    return off && expand_beacon(p,p+len+8,off) && beacon_reply(p,p+len+8,t);
}
""")
        # CC may include a driver subcommand, e.g. "zig cc".
        cc = shlex.split(os.environ.get("CC", "cc"))
        if os.name == "nt" and os.environ.get("PICO_MSVC"):
            subprocess.run([os.environ["PICO_MSVC"], "/nologo", "/LD", "/O2", "/std:c11", "/GS-",
                            str(c), "/link", "/noentry", "/nodefaultlib", "/out:"+str(lib)], cwd=d, check=True)
        else:
            subprocess.run([*cc, "-shared", "-O2", "-fPIC", str(c), "-o", str(lib)], check=True)
        cls.dll = ctypes.CDLL(str(lib))
        cls.fn = cls.dll.handle
        cls.fn.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_uint64]
        cls.fn.restype = ctypes.c_int

    @classmethod
    def tearDownClass(cls):
        if os.name == "nt":
            import _ctypes
            _ctypes.FreeLibrary(cls.dll._handle)
        cls.tmp.cleanup()

    def apply(self, pkt):
        buf = ctypes.create_string_buffer(pkt)
        action = self.fn(buf, len(pkt), 0x0102030405060708)
        return action, bytes(buf.raw[:len(pkt)])

    def test_unicast_reply_sequence_timestamp_and_checksums(self):
        for tags in [(), (0x8100,), (0x88a8,0x8100)]:
            pkt = frame(tags)
            action, reply = self.apply(pkt)
            self.assertEqual(action, 1)
            self.assertEqual(reply[:12], pkt[6:12]+pkt[:6])
            start = 14 + 4*len(tags)
            ip, udp = reply[start:start+20], reply[start+20:]
            self.assertEqual(reply[12:start], pkt[12:start])
            self.assertEqual(checksum(ip), 0)
            self.assertEqual(ip[12:], socket.inet_aton(SINK)+socket.inet_aton(ROUTER))
            self.assertEqual(checksum(ip[12:]+b"\0\x11\0\x24"+udp), 0)
            self.assertEqual(struct.unpack_from("!HH", udp), (PORT,33222))
            self.assertEqual(BEACON.unpack(udp[8:]), (TOKEN,33,0x0102030405060708))

    def test_other_traffic_and_truncated_frames_pass_unchanged(self):
        pkt = frame()
        for bad in [frame(token=b"x"*16), frame(dst="10.237.1.3"), frame(port=9000),
                    frame(fragment=8192),pkt[:-1]+b"\1", *(pkt[:n] for n in range(len(pkt)))]:
            self.assertEqual(self.apply(bad), (0,bad))

    def test_compact_request_produces_identical_full_reply(self):
        fn = self.dll.compact
        fn.argtypes = self.fn.argtypes
        for tags in [(), (0x8100,), (0x88a8,0x8100)]:
            full = frame(tags)
            ip = 14+4*len(tags)
            pkt = bytearray(full[:-8])
            pkt[ip+3], pkt[ip+25] = 48,28
            pkt[ip+10:ip+12] = b'\0\0'
            pkt[ip+10:ip+12] = struct.pack('!H',checksum(pkt[ip:ip+20]))
            buf = ctypes.create_string_buffer(bytes(pkt),len(full))
            self.assertEqual(fn(buf,len(pkt),0x0102030405060708),1)
            self.assertEqual(buf.raw,self.apply(full)[1])
            pkt[ip+28] ^= 1
            bad = ctypes.create_string_buffer(bytes(pkt),len(full))
            self.assertEqual(fn(bad,len(pkt),0),0)

    def test_paired_beacon_preserves_data_message_id_on_echo(self):
        pkt = frame()
        paired = pkt[:-8] + struct.pack('!II', 0x42415443, 918)
        action, reply = self.apply(paired)
        self.assertEqual(action, 1)
        self.assertEqual(BEACON.unpack(reply[-28:]), (TOKEN,33,0x0102030405060708))
        scheduled = pkt[:-8] + struct.pack('!II', 0x53000017, 918)
        self.assertEqual(self.apply(scheduled), (1,reply))
        for packet in (scheduled, reply):
            self.assertEqual(struct.unpack_from('!H', packet, 16)[0], 56)
            self.assertEqual(struct.unpack_from('!H', packet, 38)[0]-8, 28)
        for tag,flow in ((0,918),(0x42415443,0),(1234,918),(0x53000000,918),(0x53000017,0)):
            bad = pkt[:-8] + struct.pack('!II', tag, flow)
            self.assertEqual(self.apply(bad), (0,bad))


class ClockTests(unittest.TestCase):
    def test_offset_and_return_path_asymmetry(self):
        for offset in [20_000_000, -20_000_000]:
            cal = {"low":offset-1000,"high":offset+1000}
            for back in [4_000_000,40_000_000]:
                self.assertEqual(forward_bounds(100_000_000,115_000_000+offset,
                                 115_000_000+back,cal,cal), (14_999_000,15_001_000))

    def test_disjoint_and_impossible_intervals(self):
        a = dict(low=10, high=30)
        self.assertIsNone(forward_bounds(100,130,160,a,dict(low=31,high=51)))
        self.assertIsNone(forward_bounds(100,200,110,a,a))

    def test_udp_router_with_control_clock_and_delayed_feedback(self):
        ip = "127.0.0.1"
        done = threading.Event()
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as data, socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as clock:
            data.bind((ip, PORT))
            clock.bind((ip,0))
            def serve(sock, control):
                sock.settimeout(.05)
                while not done.is_set():
                    try:
                        packet, peer = sock.recvfrom(128)
                    except socket.timeout:
                        continue
                    rx = time.monotonic_ns()
                    key, seq, sent = BEACON.unpack(packet)
                    if control:
                        reply = CLOCK.pack(key,seq,sent,rx,time.monotonic_ns())
                    else:
                        time.sleep(.006)
                        reply = BEACON.pack(key,seq,rx)
                    sock.sendto(reply,peer)
            threads = [threading.Thread(target=serve,args=(s,c)) for s,c in [(data,False),(clock,True)]]
            for t in threads: t.start()
            try:
                report = capture({"sink-1":dict(router=ip,sink=ip,control=clock.getsockname())}, TOKEN, 4, 100)
                self.assertEqual([r["status"] for r in report["samples"]], ["ok"]*4)
                for row in report["samples"]:
                    self.assertGreater(row["reply_router_ns"]-row["tx_router_ns"],5_000_000)
            finally:
                done.set()
                for t in threads: t.join()


if __name__ == "__main__":
    unittest.main()
