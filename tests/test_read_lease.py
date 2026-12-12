"""Lease-based read check: only a leader with majority contact serves."""

import unittest

from tests.cluster import Cluster


class TestReadLease(unittest.TestCase):
    def test_leader_with_majority_can_serve_read(self):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        for _ in range(100):
            cluster.step()
        self.assertTrue(leader.can_serve_read())
        follower = next(n for n in cluster.nodes.values() if n.id != leader.id)
        self.assertFalse(follower.can_serve_read())

    def test_partitioned_leader_cannot_serve_read(self):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        cluster.transport.partition(leader.id)
        for _ in range(200):
            cluster.step()
        self.assertFalse(leader.can_serve_read())

    def test_single_node_can_serve_read(self):
        cluster = Cluster(["only"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        self.assertTrue(cluster.nodes["only"].can_serve_read())


if __name__ == "__main__":
    unittest.main()
