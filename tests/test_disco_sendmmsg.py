import ctypes as c
import errno
import socket
import sys
import unittest
from unittest.mock import Mock, patch

from disco_sendmmsg import BatchSender, MultiMsg
from disco_udp import ACCESS, DATA


class BatchTests(unittest.TestCase):
    def test_short_write_advances_without_repeating_accepted_packets(self):
        result = []
        def send(fd, ptr, remaining, flags):
            msg = c.cast(ptr,c.POINTER(MultiMsg))[0]
            data = c.string_at(msg.header.iov.contents.base,msg.header.iov.contents.size)
            result.append((remaining,DATA.unpack_from(data),ACCESS.unpack_from(data,DATA.size)))
            if len(result)==1:
                c.set_errno(errno.EINTR)
                return -1
            return 1
        with patch('disco_sendmmsg.c.CDLL') as libc:
            libc.return_value.sendmmsg.side_effect = send
            sender = BatchSender(['127.0.0.1','127.0.0.2'],5000,2)
            stamps,calls = sender.send(Mock(),42,9,1,[1000,0],b'ACC1',50,[3,4])
        self.assertEqual((calls,len(stamps)),(5,4))
        self.assertEqual([(n,h[6],h[4],a) for n,h,a in result],
                         [(4,0,0,(b'ACC1',53)),(4,0,0,(b'ACC1',53)),(3,0,1,(b'ACC1',53)),
                          (2,1,0,(b'ACC1',54)),(1,1,1,(b'ACC1',54))])

    @unittest.skipUnless(sys.platform=='linux','Linux sendmmsg')
    def test_real_udp_datagrams(self):
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sink, socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as src:
            sink.bind(('127.0.0.1',0))
            sink.settimeout(1)
            sender = BatchSender(['127.0.0.1'],sink.getsockname()[1],2)
            _,calls = sender.send(src,10,7,0,[0],None,0,None)
            self.assertEqual(calls,1)
            self.assertEqual([DATA.unpack_from(sink.recv(128))[4] for _ in range(2)],[0,1])
