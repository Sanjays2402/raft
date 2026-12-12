"""Persistent state round-trips through both storage backends."""

import os
import tempfile
import unittest

from raft.log import LogEntry
from raft.storage import FileStorage, MemoryStorage


class TestStorage(unittest.TestCase):
    def _roundtrip(self, storage):
        entries = [LogEntry(term=1, command={"op": "set", "k": "v"}), LogEntry(term=2, command="x")]
        storage.save(3, "n2", entries)
        term, voted_for, loaded = storage.load()
        self.assertEqual(term, 3)
        self.assertEqual(voted_for, "n2")
        self.assertEqual([e.to_dict() for e in loaded], [e.to_dict() for e in entries])

    def test_memory_storage(self):
        self._roundtrip(MemoryStorage())

    def test_file_storage(self):
        with tempfile.TemporaryDirectory() as d:
            self._roundtrip(FileStorage(os.path.join(d, "n1.json")))

    def test_file_storage_empty_on_first_load(self):
        with tempfile.TemporaryDirectory() as d:
            term, voted_for, entries = FileStorage(os.path.join(d, "new.json")).load()
            self.assertEqual(term, 0)
            self.assertIsNone(voted_for)
            self.assertEqual(entries, [])


if __name__ == "__main__":
    unittest.main()


class TestMemoryStorageIsolation(unittest.TestCase):
    def test_mutating_saved_entries_does_not_corrupt_storage(self):
        storage = MemoryStorage()
        entry = LogEntry(term=1, command={"op": "set", "value": 1})
        storage.save(1, "n1", [entry])
        entry.command["value"] = 999
        entry.term = 7
        _, _, loaded = storage.load()
        self.assertEqual(loaded[0].term, 1)
        self.assertEqual(loaded[0].command["value"], 1)

    def test_mutating_loaded_entries_does_not_corrupt_storage(self):
        storage = MemoryStorage()
        storage.save(1, "n1", [LogEntry(term=1, command={"value": 1})])
        _, _, loaded = storage.load()
        loaded[0].command["value"] = 999
        _, _, reloaded = storage.load()
        self.assertEqual(reloaded[0].command["value"], 1)


class TestFileStorageDurability(unittest.TestCase):
    def test_save_leaves_no_temp_files_and_reloads(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "sub", "n1.json")
            storage = FileStorage(path)
            storage.save(2, "n2", [LogEntry(term=2, command="x")])
            storage.save(3, None, [LogEntry(term=2, command="x")])
            leftovers = [n for n in os.listdir(os.path.dirname(path))
                         if n.endswith(".tmp")]
            self.assertEqual(leftovers, [])
            term, voted_for, entries = FileStorage(path).load()
            self.assertEqual((term, voted_for), (3, None))
            self.assertEqual([e.command for e in entries], ["x"])
