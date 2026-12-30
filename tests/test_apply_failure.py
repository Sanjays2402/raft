"""A failing apply_fn must not cause a committed entry to be skipped."""

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from raft.rpc import append_entries_response
from tests.cluster import Cluster


class TestApplyFailure(unittest.TestCase):
    def test_concurrent_replies_apply_an_entry_once(self):
        cluster = Cluster(["a", "b", "c"])
        cluster.run_until(lambda: len(cluster.leaders()) == 1)
        leader = cluster.leader()
        index = leader.submit("increment")
        applied = []
        applying = threading.Event()
        release = threading.Event()
        another = threading.Event()

        def apply(i, command):
            applied.append(i)
            if applying.is_set():
                another.set()
            applying.set()
            self.assertTrue(release.wait(5))

        leader.apply_fn = apply
        replies = [append_entries_response(peer, leader.current_term, True, index)
                   for peer in leader.peers]
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(leader.handle_message, replies[0])
            try:
                self.assertTrue(applying.wait(5))
                second = pool.submit(leader.handle_message, replies[1])
                another.wait(0.2)  # give an unguarded second callback a chance to enter
            finally:
                release.set()
            first.result()
            second.result()
        self.assertEqual(applied, [index])
        self.assertEqual(leader.last_applied, index)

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
