"""Send a DISCO update with Linux sendmmsg on the sender's existing IPv4 socket."""
import ctypes as c
import errno
import select
import socket
import time

from disco_udp import ACCESS, DATA, DATA_MAGIC


class Address(c.Structure):
    _fields_ = [('family', c.c_ushort), ('port', c.c_ushort), ('ip', c.c_ubyte*4), ('padding', c.c_ubyte*8)]


class Iovec(c.Structure):
    _fields_ = [('base', c.c_void_p), ('size', c.c_size_t)]


class Msg(c.Structure):
    _fields_ = [('name', c.c_void_p), ('namelen', c.c_uint), ('iov', c.POINTER(Iovec)),
                ('iovlen', c.c_size_t), ('control', c.c_void_p), ('controllen', c.c_size_t),
                ('flags', c.c_int)]


class MultiMsg(c.Structure):
    _fields_ = [('header', Msg), ('length', c.c_uint)]


class BatchSender:
    def __init__(self, clients, port, packets):
        self.packets = packets
        self.receivers = len(clients)
        self.count = packets*self.receivers
        self.size = DATA.size+64
        self.data = bytearray(self.size*self.count)
        self.buffer = (c.c_char*len(self.data)).from_buffer(self.data)
        self.messages = (MultiMsg*self.count)()
        self.addresses = (Address*self.receivers)()
        self.iovs = (Iovec*self.count)()
        for receiver, ip in enumerate(clients):
            address = self.addresses[receiver]
            address.family, address.port = socket.AF_INET, socket.htons(port)
            address.ip[:] = socket.inet_aton(ip)
            for j in range(packets):
                k = receiver*packets+j
                self.iovs[k] = Iovec(c.addressof(self.buffer)+k*self.size, self.size)
                self.messages[k].header = Msg(c.addressof(address), c.sizeof(Address),
                                              c.pointer(self.iovs[k]), 1, None, 0, 0)
        self.call = c.CDLL(None, use_errno=True).sendmmsg
        self.call.argtypes = [c.c_int, c.c_void_p, c.c_uint, c.c_int]
        self.call.restype = c.c_int

    def send(self, sock, flow, message, reference, holds, tag, release, offsets):
        for k in range(self.count):
            receiver, j = divmod(k, self.packets)
            off = k*self.size
            DATA.pack_into(self.data, off, DATA_MAGIC, flow, message, holds[receiver], j,
                           self.packets, receiver, self.receivers, reference, 1)
            if tag:
                target = release+offsets[receiver] if release and offsets[receiver] is not None else 0
                ACCESS.pack_into(self.data, off+DATA.size, tag, target)
        stamps = []
        calls = 0
        while len(stamps) < self.count:
            pos = len(stamps)
            ptr = c.byref(self.messages, pos*c.sizeof(MultiMsg))
            wall, mono = time.time_ns(), time.monotonic_ns()
            n = self.call(sock.fileno(), ptr, self.count-pos, 0)
            calls += 1
            if n < 0:
                err = c.get_errno()
                if err == errno.EINTR:
                    continue
                if err in (errno.EAGAIN,errno.EWOULDBLOCK):
                    select.select([], [sock], [])
                    continue
                raise OSError(err, f'sendmmsg failed after submitting {pos}/{self.count}')
            if not 0 < n <= self.count-pos:
                raise RuntimeError('Invalid sendmmsg completion count')
            stamps.extend([(wall,mono)]*n)
        return stamps, calls
