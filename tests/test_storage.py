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


class TestFileStorageCorruption(unittest.TestCase):
    def _load_raw(self, raw):
        import json as _json
        d = tempfile.mkdtemp()
        path = os.path.join(d, "n1.json")
        with open(path, "w") as f:
            f.write(raw if isinstance(raw, str) else _json.dumps(raw))
        return FileStorage(path).load()

    def test_corrupt_json_raises_storage_error(self):
        from raft.storage import StorageError
        with self.assertRaises(StorageError):
            self._load_raw("{not json")

    def test_negative_term_raises(self):
        from raft.storage import StorageError
        with self.assertRaises(StorageError):
            self._load_raw({"current_term": -1, "voted_for": None, "log": []})

    def test_decreasing_log_terms_raise(self):
        from raft.storage import StorageError
        with self.assertRaises(StorageError):
            self._load_raw({"current_term": 3, "voted_for": None, "log": [
                {"term": 2, "command": "a"}, {"term": 1, "command": "b"}]})

    def test_log_term_above_current_term_raises(self):
        from raft.storage import StorageError
        with self.assertRaises(StorageError):
            self._load_raw({"current_term": 1, "voted_for": None, "log": [
                {"term": 2, "command": "a"}]})
