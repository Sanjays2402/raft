"""A single-node cluster is its own majority and must commit on submit."""

import unittest

from raft.node import LEADER, RaftNode
from raft.storage import MemoryStorage
from raft.transport import LocalTransport
from tests.cluster import Cluster


class TestSingleNode(unittest.TestCase):
    def test_single_node_elects_itself_and_commits(self):
        cluster = Cluster(["only"])
        self.assertTrue(cluster.run_until(lambda: len(cluster.leaders()) == 1))
        node = cluster.nodes["only"]
        self.assertEqual(node.state, LEADER)
        index = node.submit({"op": "set", "key": "a", "value": 1})
        self.assertEqual(index, 1)
        # No followers exist to acknowledge, so commit must not wait for an
        # AppendEntries response that will never arrive.
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.last_applied, 1)
        self.assertEqual(cluster.applied["only"], [{"op": "set", "key": "a", "value": 1}])

    def test_single_node_without_pre_vote_commits(self):
        applied = []
        transport = LocalTransport()
        node = RaftNode(
            "only", [], MemoryStorage(), transport,
            apply_fn=lambda i, c: applied.append((i, c)), pre_vote=False,
        )
        transport.register("only", node.handle_message)
        node._election_deadline = 0.0
        node.tick()
        self.assertEqual(node.state, LEADER)
        node.submit("x")
        node.submit("y")
        self.assertEqual((node.commit_index, node.last_applied), (2, 2))
        self.assertEqual(applied, [(1, "x"), (2, "y")])


if __name__ == "__main__":
    unittest.main()
