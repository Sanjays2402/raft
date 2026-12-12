"""submit() rejects commands that cannot cross JSON transports/storage."""

import unittest

from tests.cluster import Cluster


class TestSubmitValidation(unittest.TestCase):
    def test_unserializable_command_rejected_before_append(self):
        cluster = Cluster(["only"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        node = cluster.nodes["only"]
        for bad in (object(), {"k": {1, 2}}, b"bytes"):
            with self.assertRaises(ValueError):
                node.submit(bad)
        self.assertEqual(node.log.last_index(), 0)
        self.assertEqual(node.commit_index, 0)
        # The log is not poisoned: a valid command still works.
        node.submit({"op": "set", "key": "a", "value": 1})
        self.assertEqual(node.commit_index, 1)


if __name__ == "__main__":
    unittest.main()
