"""AppendEntries batches are capped; followers still catch up fully."""

import unittest

from tests.cluster import Cluster


class TestBatching(unittest.TestCase):
    def test_small_batches_still_replicate_everything(self):
        cluster = Cluster(["n1", "n2", "n3"], max_entries_per_rpc=2)
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        # Partition a follower, build a backlog, then heal: catch-up must
        # page through batches of 2 until fully replicated.
        victim = next(n for n in cluster.nodes.values() if n.id != leader.id)
        cluster.transport.partition(victim.id)
        for i in range(7):
            leader.submit({"i": i})
        cluster.run_until(lambda: leader.commit_index >= 7)
        cluster.transport.heal(victim.id)
        caught = cluster.run_until(lambda: victim.commit_index >= 7)
        self.assertTrue(caught)
        self.assertEqual(cluster.applied[victim.id], [{"i": i} for i in range(7)])

    def test_invalid_batch_size_rejected(self):
        with self.assertRaises(ValueError):
            Cluster(["n1"], max_entries_per_rpc=0)


if __name__ == "__main__":
    unittest.main()
