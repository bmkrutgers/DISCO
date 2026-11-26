"""Submit one complete receiver plan to an existing local DISCO root qdisc."""
import errno
import os
import socket
import struct


HEADER = struct.Struct('=IHHII')
TCMSG = struct.Struct('=BBHiIII')
PLAN = struct.Struct('!4sIQQHBB16I')
RTM_NEWQDISC = 36
TCA_KIND, TCA_OPTIONS, DISCO_BATCH_PLAN = 1, 2, 0x3000


def attribute(kind, value):
    size = 4 + len(value)
    return struct.pack('=HH', size, kind) + value + bytes(-size % 4)


class BatchPlans:
    def __init__(self, interface, source, parent=0xffffffff):
        self.ifindex = socket.if_nametoindex(interface)
        self.source = socket.inet_aton(source)
        self.parent = parent
        self.sock = socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, socket.NETLINK_ROUTE)
        self.sock.settimeout(2)
        self.seq = 0

    def close(self):
        self.sock.close()

    def commit(self, coflow, message, packets, ref, holds, valid_until):
        self.seq += 1
        plan = PLAN.pack(self.source, coflow, message, valid_until, packets, len(holds), ref,
                         *(list(holds) + [0] * (16-len(holds))))
        body = TCMSG.pack(0, 0, 0, self.ifindex, 0xd15c0000, self.parent, 0)
        body += attribute(TCA_KIND, b'disco\0') + attribute(TCA_OPTIONS, attribute(DISCO_BATCH_PLAN, plan))
        request = HEADER.pack(HEADER.size + len(body), RTM_NEWQDISC, 5, self.seq, 0) + body
        self.sock.sendto(request, (0, 0))
        reply, peer = self.sock.recvfrom(65536)
        length, kind, _, seq, _ = HEADER.unpack_from(reply)
        if peer[0] or kind != 2 or seq != self.seq or not HEADER.size+4 <= length <= len(reply):
            raise RuntimeError('Unexpected rtnetlink plan acknowledgement')
        error, = struct.unpack_from('=i', reply, HEADER.size)
        if error == -errno.ETIME:
            return False
        if error:
            raise OSError(-error, os.strerror(-error))
        return True
