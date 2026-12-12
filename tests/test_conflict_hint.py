"""Fast log backoff via conflict hints (Raft paper section 5.3)."""

import unittest

from raft import rpc
from raft.log import LogEntry
from tests.cluster import Cluster


class TestConflictHint(unittest.TestCase):
    def test_short_follower_log_hint(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        node.log.append(LogEntry(term=1, command="a"))
        resp = node.handle_message(rpc.append_entries(
            sender="n2", term=1, leader_id="n2", prev_log_index=10,
            prev_log_term=1, entries=[], leader_commit=0))
        self.assertFalse(resp["success"])
        self.assertEqual(resp["conflict_index"], 2)
        self.assertEqual(resp["conflict_term"], 0)

    def test_term_mismatch_hint_points_at_term_start(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        for term in (1, 2, 2, 2):
            node.log.append(LogEntry(term=term, command="x"))
        resp = node.handle_message(rpc.append_entries(
            sender="n2", term=3, leader_id="n2", prev_log_index=4,
            prev_log_term=3, entries=[], leader_commit=0))
        self.assertFalse(resp["success"])
        self.assertEqual(resp["conflict_term"], 2)
        self.assertEqual(resp["conflict_index"], 2)

    def test_long_conflicting_suffix_converges(self):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        victim = next(n for n in cluster.nodes.values() if n.id != leader.id)
        # Stale suffix from term 1; move the cluster to term 2 so the
        # leader's entry genuinely conflicts with it.
        for node in cluster.nodes.values():
            node.current_term = 2
        for i in range(20):
            victim.log.append(LogEntry(term=1, command=f"stale{i}"))
        victim._persist()
        leader.submit({"op": "set", "key": "k", "value": 1})
        converged = cluster.run_until(
            lambda: all(n.log.to_dicts() == leader.log.to_dicts()
                        for n in cluster.nodes.values()))
        self.assertTrue(converged)


if __name__ == "__main__":
    unittest.main()
