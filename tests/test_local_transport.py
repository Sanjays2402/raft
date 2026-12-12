"""LocalTransport isolation semantics."""

import unittest

from raft.transport import LocalTransport


class TestLocalTransport(unittest.TestCase):
    def test_sender_mutation_does_not_rewrite_inflight_message(self):
        t = LocalTransport()
        seen = []
        t.register("n2", lambda m: seen.append(m) or None)
        msg = {"type": "x", "from": "n1", "entries": [{"term": 1}]}
        t.send("n2", msg)
        msg["entries"][0]["term"] = 99
        t.drain()
        self.assertEqual(seen[0]["entries"][0]["term"], 1)

    def test_unregister_drops_queued_messages(self):
        t = LocalTransport()
        seen = []
        t.register("n2", lambda m: seen.append(m) or None)
        t.send("n2", {"type": "x", "from": "n1"})
        t.unregister("n2")
        self.assertEqual(t.pending, 0)
        t.drain()
        self.assertEqual(seen, [])


if __name__ == "__main__":
    unittest.main()
