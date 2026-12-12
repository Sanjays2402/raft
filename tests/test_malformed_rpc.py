"""Malformed network messages are dropped, never crash the node."""

import unittest

from tests.cluster import Cluster


class TestMalformedRpc(unittest.TestCase):
    def test_garbage_messages_dropped(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        bad = [
            None, "x", 42, {}, {"type": "nope"},
            {"type": "request_vote"},
            {"type": "request_vote", "from": "n2", "term": "high",
             "candidate_id": "n2", "last_log_index": 0, "last_log_term": 0},
            {"type": "append_entries", "from": "n2", "term": 1,
             "leader_id": "n2", "prev_log_index": -1, "prev_log_term": 0,
             "entries": [], "leader_commit": 0},
            {"type": "append_entries", "from": "n2", "term": 1,
             "leader_id": "n2", "prev_log_index": 0, "prev_log_term": 0,
             "entries": "notalist", "leader_commit": 0},
            {"type": "timeout_now", "from": "n2", "term": True},
        ]
        for msg in bad:
            self.assertIsNone(node.handle_message(msg), msg)
        self.assertEqual(node.current_term, 0)
        self.assertEqual(node.log.last_index(), 0)


if __name__ == "__main__":
    unittest.main()
