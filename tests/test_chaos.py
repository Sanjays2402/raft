"""Randomized partition chaos: safety invariants must always hold.

Deterministic seeds, virtual clock. At every step: at most one leader per
term, committed prefixes agree across nodes, and applied commands are a
prefix of the leader's committed sequence with no gaps or reordering.
"""

import random
import unittest

from raft.node import LEADER
from tests.cluster import Cluster


class TestChaos(unittest.TestCase):
    def _run_chaos(self, seed, steps=3000):
        rng = random.Random(seed)
        cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=seed)
        leaders_by_term = {}
        submitted = 0
        for step in range(steps):
            action = rng.random()
            if action < 0.02:
                cluster.transport.partition(rng.choice(list(cluster.nodes)))
            elif action < 0.04:
                cluster.transport.heal(rng.choice(list(cluster.nodes)))
            elif action < 0.10:
                leader = cluster.leader()
                if leader is not None:
                    try:
                        leader.submit({"seq": submitted})
                        submitted += 1
                    except Exception:
                        pass  # transfer in progress etc: not a safety issue
            cluster.step()
            for node in cluster.nodes.values():
                if node.state == LEADER:
                    prior = leaders_by_term.setdefault(node.current_term, node.id)
                    self.assertEqual(
                        prior, node.id,
                        f"two leaders in term {node.current_term}: {prior}, {node.id}")
                self.assertLessEqual(node.last_applied, node.commit_index)
                self.assertLessEqual(node.commit_index, node.log.last_index())
            # Committed prefixes agree: any two nodes' applied sequences
            # must be prefixes of one another.
            applied = [cluster.applied[nid] for nid in cluster.nodes]
            longest = max(applied, key=len)
            for seq in applied:
                self.assertEqual(seq, longest[: len(seq)])
        # Heal everything: cluster must reconverge to one leader and
        # identical logs.
        for nid in cluster.nodes:
            cluster.transport.heal(nid)
        self.assertTrue(
            cluster.run_until(lambda: len(cluster.leaders()) == 1, timeout=20),
            "no single leader after healing")
        # Followers may hold stale uncommitted suffixes longer than the
        # leader log; Raft overwrites those when the next entry replicates,
        # so submit a marker and require full convergence after it.
        leader = cluster.leader()
        leader.submit({"seq": "final"})
        converged = cluster.run_until(
            lambda: len(cluster.leaders()) == 1
            and all(n.log.to_dicts() == cluster.leader().log.to_dicts()
                    and n.commit_index == cluster.leader().commit_index
                    for n in cluster.nodes.values()),
            timeout=20)
        self.assertTrue(converged, "cluster did not reconverge after healing")

    def test_chaos_seed_1(self):
        self._run_chaos(seed=1)

    def test_chaos_seed_7(self):
        self._run_chaos(seed=7)

    def test_chaos_seed_99(self):
        self._run_chaos(seed=99)


if __name__ == "__main__":
    unittest.main()
