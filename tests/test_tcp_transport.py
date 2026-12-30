"""TCP transport over real loopback sockets."""

import json
import socket
import threading
import time
import unittest
from unittest.mock import Mock, patch

from raft.transport import TcpTransport


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class TestTcpTransport(unittest.TestCase):
    def test_blocked_peer_does_not_block_caller_or_other_peers(self):
        peers = {"slow": ("127.0.0.1", 1), "fast": ("127.0.0.1", 2)}
        transport = TcpTransport("n1", "127.0.0.1", 0, peers)
        dialing = threading.Event()
        release = threading.Event()
        queued = threading.Event()
        delivered = threading.Event()
        fast = Mock()
        fast.send_frame.side_effect = lambda payload: delivered.set()

        def connect(peer):
            if peer == "slow":
                dialing.set()
                release.wait()
                raise socket.timeout()
            return fast

        def send():
            transport.send("slow", {"id": 0})
            queued.set()

        with patch.object(transport, "_get_conn", connect):
            caller = threading.Thread(target=send)
            caller.start()
            try:
                self.assertTrue(dialing.wait(5))
                self.assertTrue(queued.wait(2), "send waited for the network")
                for i in range(1000):
                    transport.send("slow", {"id": i})
                self.assertLess(len(transport._pending["slow"]), 1000)
                transport.send("fast", {"id": 1})
                self.assertTrue(delivered.wait(5))
                senders = list(transport._senders.values())
            finally:
                release.set()
                caller.join()
                transport.close()
        self.assertFalse(any(thread.is_alive() for thread in senders))

    def test_reconnect_sends_fresh_message_after_failure(self):
        transport = TcpTransport("n1", "127.0.0.1", 0, {"peer": ("127.0.0.1", 1)})
        failed = threading.Event()
        delivered = threading.Event()
        conn = Mock()
        conn.send_frame.side_effect = lambda payload: delivered.set()
        try:
            with patch.object(transport, "_get_conn", side_effect=[OSError(), conn]), \
                 patch.object(transport, "_drop_conn", side_effect=lambda peer: failed.set()):
                transport.send("peer", {"id": 1})
                self.assertTrue(failed.wait(5))
                message = {"id": 2}
                transport.send("peer", message)
                message["id"] = 3
                self.assertTrue(delivered.wait(5))
                self.assertEqual(json.loads(conn.send_frame.call_args.args[0]), {"id": 2})
        finally:
            transport.close()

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


class TestFrameLimits(unittest.TestCase):
    def test_oversized_frame_rejected_without_reading_payload(self):
        import struct
        from raft.transport import MAX_FRAME_BYTES, _read_frame
        a, b = socket.socketpair()
        try:
            a.sendall(struct.pack(">I", MAX_FRAME_BYTES + 1))
            self.assertIsNone(_read_frame(b))
        finally:
            a.close(); b.close()

    def test_malformed_json_does_not_kill_server(self):
        import struct
        p2 = free_port()
        received = []
        t2 = TcpTransport("n2", "127.0.0.1", p2, {})
        t2.start(lambda msg: received.append(msg) or None)
        try:
            deadline = time.time() + 5
            while time.time() < deadline:
                try:
                    raw = socket.create_connection(("127.0.0.1", p2), timeout=1)
                    break
                except OSError:
                    time.sleep(0.05)
            payload = b"not json"
            raw.sendall(struct.pack(">I", len(payload)) + payload)
            raw.close()
            # A well-formed message on a fresh connection still gets through.
            import json as _json
            good = _json.dumps({"type": "ping", "from": "n1"}).encode()
            raw = socket.create_connection(("127.0.0.1", p2), timeout=2)
            raw.sendall(struct.pack(">I", len(good)) + good)
            deadline = time.time() + 5
            while time.time() < deadline and not received:
                time.sleep(0.05)
            raw.close()
            self.assertEqual(received[0]["type"], "ping")
        finally:
            t2.close()
