"""A follower must not commit past the entries an AppendEntries carried."""

import unittest

from raft import rpc
from raft.log import LogEntry
from tests.cluster import Cluster


class TestCommitBound(unittest.TestCase):
    def test_leader_commit_capped_at_last_new_entry(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        # Stale suffix from a previous leader: 3 entries the current leader
        # (term 2) has never seen, let alone committed.
        for cmd in ("a", "b", "c"):
            node.log.append(LogEntry(term=1, command=cmd))
        node._persist()
        # Leader sends a heartbeat matching index 1 and claims commit=3
        # (its own log differs). Only index 1 is covered by this RPC.
        resp = node.handle_message(rpc.append_entries(
            sender="n2", term=2, leader_id="n2", prev_log_index=1,
            prev_log_term=1, entries=[], leader_commit=3,
        ))
        self.assertTrue(resp["success"])
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(cluster.applied["n1"], ["a"])


if __name__ == "__main__":
    unittest.main()
