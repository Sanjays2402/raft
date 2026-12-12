"""Persistent state for a Raft node.

Raft requires three pieces of state to survive a crash: ``current_term``,
``voted_for`` and the log. Everything else can be rebuilt. The node calls
``save()`` after every mutation of persistent state, so an implementation
only needs to make a single ``save()`` call durable.
"""

import copy
import json
import os
from abc import ABC, abstractmethod
from typing import Any, List, Optional, Tuple

from .log import LogEntry


class StorageError(Exception):
    """Persistent state exists but is corrupt or invalid.

    Raised instead of silently starting from empty state, which in Raft
    could mean double-voting in a term the node already voted in.
    """


class Storage(ABC):
    @abstractmethod
    def load(self) -> Tuple[int, Optional[str], List[LogEntry]]:
        """Return ``(current_term, voted_for, log_entries)``."""

    @abstractmethod
    def save(
        self, current_term: int, voted_for: Optional[str], entries: List[LogEntry]
    ) -> None:
        """Durably record the node's persistent state."""


class MemoryStorage(Storage):
    """Volatile storage. Handy for tests and embedding."""

    def __init__(self) -> None:
        self._term = 0
        self._voted_for: Optional[str] = None
        self._entries: List[LogEntry] = []

    def load(self) -> Tuple[int, Optional[str], List[LogEntry]]:
        # Deep-copy so callers mutating a loaded entry or command cannot
        # rewrite the stored persistent state behind the node's back.
        return self._term, self._voted_for, copy.deepcopy(self._entries)

    def save(
        self, current_term: int, voted_for: Optional[str], entries: List[LogEntry]
    ) -> None:
        self._term = current_term
        self._voted_for = voted_for
        self._entries = copy.deepcopy(list(entries))


class FileStorage(Storage):
    """JSON file storage with atomic writes (temp file + rename)."""

    def __init__(self, path: str) -> None:
        self.path = path

    def load(self) -> Tuple[int, Optional[str], List[LogEntry]]:
        if not os.path.exists(self.path):
            return 0, None, []
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError) as exc:
            raise StorageError(f"cannot read persistent state {self.path}: {exc}") from exc
        if not isinstance(data, dict):
            raise StorageError(f"persistent state {self.path} is not a JSON object")
        term = data.get("current_term", 0)
        voted_for = data.get("voted_for")
        raw_log = data.get("log", [])
        if isinstance(term, bool) or not isinstance(term, int) or term < 0:
            raise StorageError(f"invalid current_term in {self.path}: {term!r}")
        if voted_for is not None and not isinstance(voted_for, str):
            raise StorageError(f"invalid voted_for in {self.path}: {voted_for!r}")
        if not isinstance(raw_log, list):
            raise StorageError(f"invalid log in {self.path}: not a list")
        try:
            entries = [LogEntry.from_dict(d) for d in raw_log]
        except (KeyError, TypeError, ValueError) as exc:
            raise StorageError(f"invalid log entry in {self.path}: {exc}") from exc
        for prev, cur in zip(entries, entries[1:]):
            if cur.term < prev.term:
                raise StorageError(
                    f"log terms decrease in {self.path}: {prev.term} then {cur.term}"
                )
        if entries and entries[-1].term > term:
            raise StorageError(
                f"log term {entries[-1].term} exceeds current_term {term} in {self.path}"
            )
        return term, voted_for, entries

    def save(
        self, current_term: int, voted_for: Optional[str], entries: List[LogEntry]
    ) -> None:
        data = {
            "current_term": current_term,
            "voted_for": voted_for,
            "log": [e.to_dict() for e in entries],
        }
        # Unique temp name: a fixed ".tmp" path lets two processes (or a
        # crashed earlier save) clobber each other's in-flight write.
        tmp = f"{self.path}.{os.getpid()}.tmp"
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)
        # Fsync the directory so the rename itself survives a power loss;
        # without this the file contents are durable but the name may not be.
        dir_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
