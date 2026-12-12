"""TCP transport over real loopback sockets."""

import socket
import time
import unittest

from raft.transport import TcpTransport


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class TestTcpTransport(unittest.TestCase):
    def test_roundtrip_and_close(self):
        p1, p2 = free_port(), free_port()
        received = []
        t2 = TcpTransport("n2", "127.0.0.1", p2, {"n1": ("127.0.0.1", p1)})
        t2.start(lambda msg: received.append(msg) or {"type": "ack", "from": "n2"})
        t1 = TcpTransport("n1", "127.0.0.1", p1, {"n2": ("127.0.0.1", p2)})
        replies = []
        t1.start(lambda msg: replies.append(msg) or None)
        try:
            # Listener bind happens on a thread; retry briefly.
            deadline = time.time() + 5
            while time.time() < deadline and not received:
                t1.send("n2", {"type": "ping", "from": "n1"})
                time.sleep(0.05)
            self.assertTrue(received)
            deadline = time.time() + 5
            while time.time() < deadline and not replies:
                time.sleep(0.05)
            self.assertEqual(replies[0]["type"], "ack")
        finally:
            t1.close()
            t2.close()
            t1.close()  # idempotent
        t1.send("n2", {"type": "ping", "from": "n1"})  # no-op after close


if __name__ == "__main__":
    unittest.main()
