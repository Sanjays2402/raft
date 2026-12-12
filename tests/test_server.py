"""Server CLI parsing and demo state machine robustness."""

import unittest

from raft.server import apply_command, parse_peers


class TestParsePeers(unittest.TestCase):
    def test_valid_spec(self):
        self.assertEqual(
            parse_peers("n2=127.0.0.1:5002, n3=example.com:5003"),
            {"n2": ("127.0.0.1", 5002), "n3": ("example.com", 5003)})

    def test_empty_spec(self):
        self.assertEqual(parse_peers(""), {})

    def test_malformed_entries_raise_clear_errors(self):
        for spec in ("n2", "n2=127.0.0.1", "n2=127.0.0.1:abc",
                     "n2=127.0.0.1:70000", "=127.0.0.1:5002",
                     "n2=:5002", "n2=127.0.0.1:5002,n2=127.0.0.1:5003"):
            with self.assertRaises(ValueError, msg=spec):
                parse_peers(spec)


class TestApplyCommand(unittest.TestCase):
    def test_set_applies(self):
        state = {}
        self.assertTrue(apply_command(state, {"op": "set", "key": "a", "value": 1}))
        self.assertEqual(state, {"a": 1})

    def test_malformed_commands_ignored_not_raised(self):
        state = {}
        for cmd in (None, "x", {"op": "set"}, {"op": "set", "key": "a"},
                    {"op": "delete", "key": "a"}):
            self.assertFalse(apply_command(state, cmd))
        self.assertEqual(state, {})


if __name__ == "__main__":
    unittest.main()


class TestParsePeersIpv6(unittest.TestCase):
    def test_bracketed_ipv6(self):
        self.assertEqual(parse_peers("n2=[::1]:5002"),
                         {"n2": ("::1", 5002)})

    def test_bare_ipv6_rejected_with_hint(self):
        with self.assertRaises(ValueError):
            parse_peers("n2=::1:5002")
