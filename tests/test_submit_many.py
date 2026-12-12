"""Batched submit: atomic validation, one replication round."""

import unittest

from tests.cluster import Cluster


class TestSubmitMany(unittest.TestCase):
    def test_batch_commits_on_all_nodes(self):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        indexes = leader.submit_many([{"i": i} for i in range(5)])
        self.assertEqual(indexes, [1, 2, 3, 4, 5])
        self.assertTrue(cluster.run_until(
            lambda: all(n.commit_index >= 5 for n in cluster.nodes.values())))

    def test_bad_item_rejects_whole_batch(self):
        cluster = Cluster(["only"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        node = cluster.nodes["only"]
        with self.assertRaises(ValueError):
            node.submit_many(["ok", object()])
        self.assertEqual(node.log.last_index(), 0)

    def test_empty_batch_is_noop(self):
        cluster = Cluster(["only"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        self.assertEqual(cluster.nodes["only"].submit_many([]), [])


if __name__ == "__main__":
    unittest.main()
