"""RPCs from outside the configured peer set must not affect the node."""

import unittest

from raft import rpc
from tests.cluster import Cluster


class TestPeerValidation(unittest.TestCase):
    def test_outsider_cannot_win_vote_or_depose_leader(self):
        cluster = Cluster(["n1", "n2", "n3"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        follower = next(n for n in cluster.nodes.values() if n.id != leader.id)
        # Even with a far-future term, an unknown sender gets no vote and
        # must not bump the follower term or clear its leader.
        resp = follower.handle_message(rpc.request_vote(
            sender="ghost", term=999, candidate_id="ghost",
            last_log_index=99, last_log_term=99))
        self.assertFalse(resp["vote_granted"])
        self.assertLess(follower.current_term, 999)
        self.assertEqual(follower.leader_id, leader.id)

    def test_outsider_append_entries_rejected(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        resp = node.handle_message(rpc.append_entries(
            sender="ghost", term=5, leader_id="ghost", prev_log_index=0,
            prev_log_term=0, entries=[{"term": 5, "command": "evil"}],
            leader_commit=1))
        self.assertFalse(resp["success"])
        self.assertEqual(node.log.last_index(), 0)
        self.assertEqual(node.current_term, 0)

    def test_spoofed_candidate_id_denied(self):
        cluster = Cluster(["n1", "n2", "n3"])
        node = cluster.nodes["n1"]
        resp = node.handle_message(rpc.request_vote(
            sender="n2", term=1, candidate_id="n3",
            last_log_index=0, last_log_term=0))
        self.assertFalse(resp["vote_granted"])
        self.assertIsNone(node.voted_for)

    def test_outsider_votes_do_not_elect_candidate(self):
        cluster = Cluster(["n1", "n2", "n3"], pre_vote=False)
        node = cluster.nodes["n1"]
        node._start_real_election()
        for ghost in ("ghost1", "ghost2"):
            node.handle_message(rpc.request_vote_response(
                sender=ghost, term=node.current_term, vote_granted=True))
        self.assertNotEqual(node.state, "leader")


if __name__ == "__main__":
    unittest.main()
