"""Leader match_index must be monotonic and clamped to the leader log."""

import unittest

from raft import rpc
from tests.cluster import Cluster


class TestMatchIndex(unittest.TestCase):
    def _leader_with_entries(self, count=3):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        for i in range(count):
            leader.submit({"i": i})
        cluster.run_until(lambda: leader.commit_index >= count)
        return cluster, leader

    def test_stale_response_does_not_regress_match(self):
        _, leader = self._leader_with_entries()
        peer = leader.peers[0]
        self.assertEqual(leader._match_index[peer], 3)
        leader.handle_message(rpc.append_entries_response(
            sender=peer, term=leader.current_term, success=True, last_log_index=1))
        self.assertEqual(leader._match_index[peer], 3)
        self.assertEqual(leader._next_index[peer], 4)

    def test_match_clamped_to_leader_log(self):
        _, leader = self._leader_with_entries()
        peer = leader.peers[0]
        leader.handle_message(rpc.append_entries_response(
            sender=peer, term=leader.current_term, success=True, last_log_index=99))
        self.assertEqual(leader._match_index[peer], leader.log.last_index())


if __name__ == "__main__":
    unittest.main()
