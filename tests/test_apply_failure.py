"""A failing apply_fn must not cause a committed entry to be skipped."""

import unittest

from tests.cluster import Cluster


class TestApplyFailure(unittest.TestCase):
    def test_failed_apply_is_retried_not_skipped(self):
        cluster = Cluster(["only"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        node = cluster.nodes["only"]
        attempts = []
        state = {"fail": True}
        original = node.apply_fn

        def flaky(index, command):
            attempts.append(index)
            if state["fail"]:
                raise RuntimeError("state machine unavailable")
            original(index, command)

        node.apply_fn = flaky
        with self.assertRaises(RuntimeError):
            node.submit("a")
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.last_applied, 0)
        state["fail"] = False
        node.submit("b")  # next advancement retries index 1, then applies 2
        self.assertEqual(node.last_applied, 2)
        self.assertEqual(cluster.applied["only"], ["a", "b"])
        self.assertEqual(attempts, [1, 1, 2])


if __name__ == "__main__":
    unittest.main()
