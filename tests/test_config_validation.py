"""Misconfiguration fails fast at construction instead of churning."""

import unittest

from raft.node import RaftNode
from raft.storage import MemoryStorage
from raft.transport import LocalTransport


def make(**kwargs):
    return RaftNode("n1", ["n2", "n3"], MemoryStorage(), LocalTransport(), **kwargs)


class TestConfigValidation(unittest.TestCase):
    def test_self_in_peers_rejected(self):
        with self.assertRaises(ValueError):
            RaftNode("n1", ["n1", "n2"], MemoryStorage(), LocalTransport())

    def test_duplicate_peers_rejected(self):
        with self.assertRaises(ValueError):
            RaftNode("n1", ["n2", "n2"], MemoryStorage(), LocalTransport())

    def test_empty_node_id_rejected(self):
        with self.assertRaises(ValueError):
            RaftNode("", ["n2"], MemoryStorage(), LocalTransport())

    def test_inverted_election_timeout_rejected(self):
        with self.assertRaises(ValueError):
            make(election_timeout=(0.300, 0.150))

    def test_heartbeat_not_below_election_timeout_rejected(self):
        with self.assertRaises(ValueError):
            make(election_timeout=(0.150, 0.300), heartbeat_interval=0.150)

    def test_valid_config_accepted(self):
        node = make(election_timeout=(0.150, 0.300), heartbeat_interval=0.050)
        self.assertEqual(node.peers, ["n2", "n3"])


if __name__ == "__main__":
    unittest.main()
