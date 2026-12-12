"""Log index guards: the sentinel index must never corrupt the log."""

import unittest

from raft.log import Log, LogEntry


class TestLog(unittest.TestCase):
    def setUp(self):
        self.log = Log([LogEntry(1, "a"), LogEntry(1, "b"), LogEntry(2, "c")])

    def test_truncate_from_zero_rejected_and_log_intact(self):
        with self.assertRaises(ValueError):
            self.log.truncate_from(0)
        self.assertEqual(len(self.log), 3)

    def test_entries_from_zero_rejected(self):
        with self.assertRaises(ValueError):
            self.log.entries_from(0)

    def test_negative_term_rejected(self):
        with self.assertRaises(ValueError):
            LogEntry(term=-1, command="x")

    def test_bool_term_rejected(self):
        with self.assertRaises(ValueError):
            LogEntry(term=True, command="x")

    def test_truncate_and_slice_still_work(self):
        self.assertEqual([e.command for e in self.log.entries_from(2)], ["b", "c"])
        self.log.truncate_from(2)
        self.assertEqual([e.command for e in self.log.entries_from(1)], ["a"])
        self.assertEqual(self.log.last_term(), 1)


if __name__ == "__main__":
    unittest.main()
