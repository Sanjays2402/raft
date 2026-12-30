"""Raft consensus node: leader election and log replication.

The node is deliberately decoupled from I/O. It serializes calls but starts no
threads: the host drives it by calling :meth:`tick` on a schedule and routing
inbound RPC dicts to :meth:`handle_message`. Outbound RPCs go through the
injected ``Transport``. Time comes from the injected ``clock`` and randomness
from the injected ``rng``, which makes the whole state machine deterministic
under test.

Committed log entries are handed to ``apply_fn(index, command)`` in log
order. The node knows nothing about what commands mean.
"""

import json
import random
import threading
import time
from functools import wraps
from typing import Any, Callable, Dict, List, Optional

from .log import Log, LogEntry
from .rpc import (
    append_entries,
    append_entries_response,
    request_vote,
    request_vote_response,
    timeout_now,
)
from .storage import Storage

FOLLOWER = "follower"
PRE_CANDIDATE = "pre-candidate"
CANDIDATE = "candidate"
LEADER = "leader"


class NotLeaderError(Exception):
    """Raised by :meth:`RaftNode.submit` when called on a non-leader."""

    def __init__(self, leader_id: Optional[str] = None) -> None:
        self.leader_id = leader_id
        hint = f" (leader is {leader_id})" if leader_id else ""
        super().__init__(f"not the leader{hint}")


class TransferInProgressError(Exception):
    """Raised by :meth:`RaftNode.submit` while a leadership transfer is pending."""

    def __init__(self, target: str) -> None:
        self.target = target
        super().__init__(f"leadership transfer to {target} in progress")


def _serialized(method):
    """Treat each public call as one step, including persistence and apply_fn."""
    @wraps(method)
    def call(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)

    return call


class RaftNode:
    def __init__(
        self,
        node_id: str,
        peer_ids: List[str],
        storage: Storage,
        transport: Any,
        *,
        apply_fn: Optional[Callable[[int, Any], None]] = None,
        election_timeout: tuple = (0.150, 0.300),
        heartbeat_interval: float = 0.050,
        clock: Optional[Callable[[], float]] = None,
        rng: Optional[random.Random] = None,
        pre_vote: bool = True,
        max_entries_per_rpc: int = 100,
    ) -> None:
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("node_id must be a non-empty string")
        peers = list(peer_ids)
        if node_id in peers:
            raise ValueError("peer_ids must not contain the node's own id")
        if len(set(peers)) != len(peers):
            raise ValueError("peer_ids must not contain duplicates")
        if any(not isinstance(peer, str) or not peer for peer in peers):
            raise ValueError("peer_ids must be non-empty strings")
        low, high = election_timeout
        if not (0 < low <= high):
            raise ValueError("election_timeout must satisfy 0 < low <= high")
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        if max_entries_per_rpc < 1:
            raise ValueError("max_entries_per_rpc must be at least 1")
        if heartbeat_interval >= low:
            # Heartbeats slower than the shortest election timeout make
            # followers time out between heartbeats and churn leadership.
            raise ValueError(
                "heartbeat_interval must be below the minimum election timeout"
            )
        # An apply callback may inspect status() on this same thread.
        self._lock = threading.RLock()
        self.id = node_id
        self.peers = peers
        self.storage = storage
        self.transport = transport
        self.apply_fn = apply_fn or (lambda index, command: None)
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.clock = clock or time.monotonic
        self.rng = rng or random.Random()
        self.pre_vote = pre_vote
        self.max_entries_per_rpc = max_entries_per_rpc

        # Persistent state (survives crashes via storage).
        term, voted_for, entries = storage.load()
        self.current_term: int = term
        self.voted_for: Optional[str] = voted_for
        self.log = Log(entries)

        # Volatile state.
        self.state: str = FOLLOWER
        self.leader_id: Optional[str] = None
        self.commit_index: int = 0
        self.last_applied: int = 0
        self._votes_received: set = set()
        self._next_index: Dict[str, int] = {}
        self._match_index: Dict[str, int] = {}
        self._last_leader_contact: float = float("-inf")
        self._transfer_target: Optional[str] = None
        self._transfer_deadline: float = 0.0
        self._leader_since: float = 0.0
        self._peer_ack_at: Dict[str, float] = {}
        self._metrics: Dict[str, int] = {
            "elections_started": 0,
            "pre_votes_started": 0,
            "votes_granted": 0,
            "append_entries_sent": 0,
            "append_entries_received": 0,
            "entries_submitted": 0,
            "entries_applied": 0,
            "leader_lease_stepdowns": 0,
        }

        now = self.clock()
        self._election_deadline = now + self._random_timeout()
        self._heartbeat_deadline = 0.0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @_serialized
    def tick(self) -> None:
        """Advance timers. Call frequently (e.g. every 5-10 ms)."""
        now = self.clock()
        if self.state == LEADER:
            if self.peers and self._lease_expired(now):
                self._metrics["leader_lease_stepdowns"] += 1
                # Partitioned away from a majority: a new leader may
                # already exist. Step down rather than keep accepting
                # submits that can never commit.
                self._become_follower(self.current_term)
                return
            if self._transfer_target is not None and now >= self._transfer_deadline:
                self._transfer_target = None  # target never caught up; give up
            if now >= self._heartbeat_deadline:
                for peer in self.peers:
                    self._replicate_to(peer)
                self._heartbeat_deadline = now + self.heartbeat_interval
        elif now >= self._election_deadline:
            self._start_election()

    @_serialized
    def handle_message(self, msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Process one inbound RPC. Returns a response dict, if any.

        Malformed messages (not a dict, missing or mistyped fields) are
        dropped instead of raising: they arrive from the network, and one
        bad frame must not crash the host's tick/reader loop.
        """
        if not isinstance(msg, dict):
            return None
        required = {
            "request_vote": ("from", "term", "candidate_id",
                             "last_log_index", "last_log_term"),
            "append_entries": ("from", "term", "leader_id", "prev_log_index",
                               "prev_log_term", "entries", "leader_commit"),
            "request_vote_response": ("from", "term", "vote_granted"),
            "append_entries_response": ("from", "term", "success",
                                        "last_log_index"),
            "timeout_now": ("from", "term"),
        }
        fields = required.get(msg.get("type"))
        if fields is None:
            return None
        if any(field not in msg for field in fields):
            return None
        int_fields = ("term", "last_log_index", "last_log_term",
                      "prev_log_index", "prev_log_term", "leader_commit")
        for field in int_fields:
            if field in msg and (isinstance(msg[field], bool)
                                 or not isinstance(msg[field], int)
                                 or msg[field] < 0):
                return None
        if msg.get("type") == "append_entries" and not isinstance(msg["entries"], list):
            return None
        msg_type = msg.get("type")
        if msg_type == "request_vote":
            return self._on_request_vote(msg)
        if msg_type == "append_entries":
            return self._on_append_entries(msg)
        if msg_type == "request_vote_response":
            self._on_request_vote_response(msg)
        elif msg_type == "append_entries_response":
            self._on_append_entries_response(msg)
        elif msg_type == "timeout_now":
            self._on_timeout_now(msg)
        return None

    @_serialized
    def status(self) -> Dict[str, Any]:
        """A JSON-serializable snapshot of this node, for logs and monitoring.

        ``next_index`` and ``match_index`` are only populated on the leader.
        """
        return {
            "id": self.id,
            "state": self.state,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "peers": list(self.peers),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": self.log.last_index(),
            "last_log_term": self.log.last_term(),
            "pre_vote": self.pre_vote,
            "transfer_target": self._transfer_target,
            "voted_for": self.voted_for,
            "applied_lag": self.commit_index - self.last_applied,
            "metrics": dict(self._metrics),
            "next_index": dict(self._next_index) if self.state == LEADER else {},
            "match_index": dict(self._match_index) if self.state == LEADER else {},
        }

    @_serialized
    def can_serve_read(self) -> bool:
        """Lease-based linearizable read check.

        True only on a leader that has committed an entry in its current
        term (Raft dissertation section 6.4) and heard from a majority recently
        enough that no other leader can have been elected in the meantime
        (followers cannot time out before the minimum election timeout,
        and the leader lease uses the maximum). Single-node clusters do
        not require peer contact. Callers should still only read state applied
        up to ``commit_index``.
        """
        if self.state != LEADER:
            return False
        if self.commit_index == 0 or self.log.term_at(self.commit_index) != self.current_term:
            return False
        if not self.peers:
            return True
        return not self._lease_expired(self.clock())

    @_serialized
    def transfer_leadership(self, target: str) -> None:
        """Hand leadership to ``target``, a peer that is caught up with the log.

        While the transfer is pending, :meth:`submit` raises
        :class:`TransferInProgressError`. If the target has not caught up
        within one election timeout, the transfer is abandoned and the leader
        resumes normal operation.
        """
        if self.state != LEADER:
            raise NotLeaderError(self.leader_id)
        if target not in self.peers:
            raise ValueError(f"unknown peer: {target!r}")
        self._transfer_target = target
        self._transfer_deadline = self.clock() + self.election_timeout[1]
        self._maybe_send_timeout_now()

    @_serialized
    def submit(self, command: Any) -> int:
        """Append a command to the log. Only valid on the leader.

        Returns the 1-based log index of the new entry. Raises
        :class:`NotLeaderError` on followers and candidates.
        """
        if self.state != LEADER:
            raise NotLeaderError(self.leader_id)
        if self._transfer_target is not None:
            raise TransferInProgressError(self._transfer_target)
        # Commands cross the TCP transport and file storage as JSON.
        # Reject anything unserializable now, before it enters the log:
        # appending first would poison the log with an entry that can
        # never be persisted or replicated.
        try:
            json.dumps(command)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"command is not JSON-serializable: {exc}") from exc
        entry = LogEntry(term=self.current_term, command=command)
        self._metrics["entries_submitted"] += 1
        self.log.append(entry)
        self._persist()
        # A single-node cluster is its own majority, so the entry commits
        # immediately. In larger clusters this is a no-op until followers
        # acknowledge, because _advance_commit_index counts replicas.
        self._advance_commit_index()
        for peer in self.peers:
            self._replicate_to(peer)
        return self.log.last_index()

    @_serialized
    def submit_many(self, commands: List[Any]) -> List[int]:
        """Append several commands with one persist and one replication round.

        All commands are validated before any is appended, so a bad item
        rejects the whole batch instead of leaving a partial prefix in the
        log. Returns the log index of each command.
        """
        if self.state != LEADER:
            raise NotLeaderError(self.leader_id)
        if self._transfer_target is not None:
            raise TransferInProgressError(self._transfer_target)
        for command in commands:
            try:
                json.dumps(command)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"command is not JSON-serializable: {exc}") from exc
        indexes = []
        for command in commands:
            self.log.append(LogEntry(term=self.current_term, command=command))
            self._metrics["entries_submitted"] += 1
            indexes.append(self.log.last_index())
        if indexes:
            self._persist()
            self._advance_commit_index()
            for peer in self.peers:
                self._replicate_to(peer)
        return indexes

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _is_peer(self, node_id: Any) -> bool:
        return node_id in self.peers

    def _majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _persist(self) -> None:
        self.storage.save(self.current_term, self.voted_for, self.log.entries_from(1))

    def _random_timeout(self) -> float:
        low, high = self.election_timeout
        return self.rng.uniform(low, high)

    def _reset_election_deadline(self) -> None:
        self._election_deadline = self.clock() + self._random_timeout()

    def _log_up_to_date(self, candidate_term: int, candidate_index: int) -> bool:
        """Raft's election restriction: is the candidate's log at least as current?"""
        our_term = self.log.last_term()
        return candidate_term > our_term or (
            candidate_term == our_term and candidate_index >= self.log.last_index()
        )

    # -- state transitions -------------------------------------------

    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._persist()
        self.state = FOLLOWER
        self.leader_id = None
        self._votes_received.clear()
        self._transfer_target = None
        self._reset_election_deadline()

    def _start_election(self) -> None:
        """Begin an election, probing with a PreVote first when enabled."""
        if self.pre_vote:
            self._start_pre_vote()
        else:
            self._start_real_election()

    def _start_pre_vote(self) -> None:
        self._metrics["pre_votes_started"] += 1
        # PreVote leaves term and voted_for alone, so a node cut off from the
        # cluster cannot inflate its term and depose a healthy leader later.
        self.state = PRE_CANDIDATE
        self.leader_id = None
        self._votes_received = {self.id}
        self._reset_election_deadline()
        if len(self._votes_received) >= self._majority():
            self._start_real_election()
            return
        msg = request_vote(
            sender=self.id,
            term=self.current_term + 1,
            candidate_id=self.id,
            last_log_index=self.log.last_index(),
            last_log_term=self.log.last_term(),
            pre_vote=True,
        )
        for peer in self.peers:
            self.transport.send(peer, msg)

    def _start_real_election(self) -> None:
        self._metrics["elections_started"] += 1
        self.current_term += 1
        self.voted_for = self.id
        self._persist()
        self.state = CANDIDATE
        self.leader_id = None
        self._votes_received = {self.id}
        self._reset_election_deadline()
        if len(self._votes_received) >= self._majority():
            # Single-node cluster: already have a quorum.
            self._become_leader()
            return
        msg = request_vote(
            sender=self.id,
            term=self.current_term,
            candidate_id=self.id,
            last_log_index=self.log.last_index(),
            last_log_term=self.log.last_term(),
        )
        for peer in self.peers:
            self.transport.send(peer, msg)

    def _lease_expired(self, now: float) -> bool:
        # Grace period after election, then require acknowledgements from
        # enough peers to form a majority within one max election timeout.
        if now - self._leader_since < self.election_timeout[1]:
            return False
        needed = self._majority() - 1  # peers, excluding self
        recent = sum(
            1 for peer in self.peers
            if now - self._peer_ack_at.get(peer, float("-inf"))
            < self.election_timeout[1]
        )
        return recent < needed

    def _become_leader(self) -> None:
        self.state = LEADER
        self._leader_since = self.clock()
        self._peer_ack_at = {}
        self.leader_id = self.id
        self._votes_received.clear()
        last = self.log.last_index()
        for peer in self.peers:
            self._next_index[peer] = last + 1
            self._match_index[peer] = 0
        self._heartbeat_deadline = 0.0  # announce immediately on next tick
        for peer in self.peers:
            self._replicate_to(peer)

    # -- leader replication ------------------------------------------

    def _replicate_to(self, peer: str) -> None:
        next_idx = self._next_index.get(peer, 1)
        prev_index = next_idx - 1
        msg = append_entries(
            sender=self.id,
            term=self.current_term,
            leader_id=self.id,
            prev_log_index=prev_index,
            prev_log_term=self.log.term_at(prev_index),
            entries=[
                e.to_dict()
                for e in self.log.entries_from(next_idx)[: self.max_entries_per_rpc]
            ],
            leader_commit=self.commit_index,
        )
        self._metrics["append_entries_sent"] += 1
        self.transport.send(peer, msg)

    def _advance_commit_index(self) -> None:
        # Only entries from the current term can be committed by counting
        # replicas (Figure 8 in the Raft paper).
        for index in range(self.commit_index + 1, self.log.last_index() + 1):
            if self.log.term_at(index) != self.current_term:
                continue
            replicated = 1  # the leader itself
            for peer in self.peers:
                if self._match_index.get(peer, 0) >= index:
                    replicated += 1
            if replicated >= self._majority():
                self.commit_index = index
        self._apply_committed()

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            index = self.last_applied + 1
            entry = self.log.get(index)
            if entry is not None:
                # Advance last_applied only after apply_fn succeeds. If it
                # raises, the entry stays pending and is retried on the
                # next commit advancement instead of being silently
                # skipped forever. apply_fn must therefore tolerate being
                # called again for the same index after a failure.
                self.apply_fn(index, entry.command)
                self._metrics["entries_applied"] += 1
            self.last_applied = index

    # -- RPC handlers -------------------------------------------------

    def _on_request_vote(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        if msg.get("pre_vote"):
            return self._on_pre_vote(msg)
        if not self._is_peer(msg.get("from")) or msg.get("candidate_id") != msg.get("from"):
            return request_vote_response(
                sender=self.id, term=self.current_term, vote_granted=False
            )
        term = msg["term"]
        if term > self.current_term:
            self._become_follower(term)
        granted = False
        if term == self.current_term:
            candidate = msg["candidate_id"]
            log_ok = self._log_up_to_date(
                msg["last_log_term"], msg["last_log_index"]
            )
            if (self.voted_for is None or self.voted_for == candidate) and log_ok:
                granted = True
                self._metrics["votes_granted"] += 1
                self.voted_for = candidate
                self._persist()
                self._reset_election_deadline()
        return request_vote_response(
            sender=self.id, term=self.current_term, vote_granted=granted
        )

    def _on_pre_vote(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        # Grant only if we have not heard from a leader within the minimum
        # election timeout, so a live leader is never displaced by a PreVote.
        # Nothing here mutates term or voted_for.
        if not self._is_peer(msg.get("from")) or msg.get("candidate_id") != msg.get("from"):
            return request_vote_response(
                sender=self.id, term=self.current_term,
                vote_granted=False, pre_vote=True,
            )
        heard_recently = (
            self.clock() - self._last_leader_contact < self.election_timeout[0]
        )
        granted = (
            self.state != LEADER
            and not heard_recently
            and msg["term"] > self.current_term
            and self._log_up_to_date(msg["last_log_term"], msg["last_log_index"])
        )
        return request_vote_response(
            sender=self.id,
            term=self.current_term,
            vote_granted=granted,
            pre_vote=True,
        )

    def _on_request_vote_response(self, msg: Dict[str, Any]) -> None:
        if not self._is_peer(msg.get("from")):
            return
        if msg["term"] > self.current_term:
            self._become_follower(msg["term"])
            return
        if msg.get("pre_vote"):
            if self.state == PRE_CANDIDATE and msg["vote_granted"]:
                self._votes_received.add(msg["from"])
                if len(self._votes_received) >= self._majority():
                    self._start_real_election()
            return
        if self.state != CANDIDATE or msg["term"] != self.current_term:
            return
        if msg["vote_granted"]:
            self._votes_received.add(msg["from"])
            if len(self._votes_received) >= self._majority():
                self._become_leader()

    def _on_append_entries(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        if not self._is_peer(msg.get("from")) or msg.get("leader_id") != msg.get("from"):
            return append_entries_response(
                sender=self.id, term=self.current_term, success=False,
                last_log_index=self.log.last_index(),
            )
        term = msg["term"]
        if term > self.current_term:
            self._become_follower(term)
        if term < self.current_term:
            return append_entries_response(
                sender=self.id,
                term=self.current_term,
                success=False,
                last_log_index=self.log.last_index(),
            )
        if self.state == LEADER:
            # Two leaders cannot legitimately share a term; keep ours.
            return append_entries_response(
                sender=self.id,
                term=self.current_term,
                success=False,
                last_log_index=self.log.last_index(),
            )
        self._metrics["append_entries_received"] += 1
        # Valid contact from the current leader: stay follower.
        self.state = FOLLOWER
        self.leader_id = msg["leader_id"]
        self._last_leader_contact = self.clock()
        self._reset_election_deadline()

        prev_index = msg["prev_log_index"]
        if prev_index > 0 and (
            prev_index > self.log.last_index()
            or self.log.term_at(prev_index) != msg["prev_log_term"]
        ):
            if prev_index > self.log.last_index():
                # Our log is shorter: leader should retry right after it.
                conflict_index = self.log.last_index() + 1
                conflict_term = 0
            else:
                # Term mismatch: point at the first entry of our
                # conflicting term so the leader can skip the whole term.
                conflict_term = self.log.term_at(prev_index)
                conflict_index = prev_index
                while (
                    conflict_index > 1
                    and self.log.term_at(conflict_index - 1) == conflict_term
                ):
                    conflict_index -= 1
            return append_entries_response(
                sender=self.id,
                term=self.current_term,
                success=False,
                last_log_index=self.log.last_index(),
                conflict_index=conflict_index,
                conflict_term=conflict_term,
            )

        # Merge entries: delete conflicts, append anything new.
        index = prev_index + 1
        for raw in msg["entries"]:
            entry = LogEntry.from_dict(raw)
            existing = self.log.get(index)
            if existing is not None and existing.term != entry.term:
                self.log.truncate_from(index)
                existing = None
            if existing is None:
                self.log.append(entry)
            index += 1
        self._persist()

        # The last index this RPC proves we share with the leader. Our log may
        # be longer: anything past this point can be a stale uncommitted tail.
        last_new_index = prev_index + len(msg["entries"])
        if msg["leader_commit"] > self.commit_index:
            # Paper, AppendEntries receiver rule 5: never commit past the
            # last entry this RPC actually carried. Our log may be longer
            # than the leader's prefix (a stale uncommitted suffix), and
            # committing into that suffix would apply entries the leader
            # never committed.
            self.commit_index = min(msg["leader_commit"], last_new_index)
            self._apply_committed()
        return append_entries_response(
            sender=self.id,
            term=self.current_term,
            success=True,
            # Not our log's last index: the leader counts this as replicated,
            # so including a stale tail would let it commit entries that no
            # majority stores.
            last_log_index=last_new_index,
        )

    def _maybe_send_timeout_now(self) -> None:
        target = self._transfer_target
        if target is None:
            return
        if self._match_index.get(target, 0) >= self.log.last_index():
            self.transport.send(target, timeout_now(sender=self.id, term=self.current_term))
            self._transfer_target = None
        else:
            self._replicate_to(target)

    def _on_timeout_now(self, msg: Dict[str, Any]) -> None:
        # Sent by the leader we just caught up with, so our term already matches.
        # Skip PreVote: the transfer is deliberate, and the other voters must
        # not refuse it because they recently heard from the old leader.
        if msg["term"] != self.current_term or self.state == LEADER:
            return
        if not self._is_peer(msg.get("from")) or msg.get("from") != self.leader_id:
            return
        self._start_real_election()

    def _on_append_entries_response(self, msg: Dict[str, Any]) -> None:
        if not self._is_peer(msg.get("from")):
            return
        if msg["term"] > self.current_term:
            self._become_follower(msg["term"])
            return
        if self.state != LEADER or msg["term"] != self.current_term:
            return
        peer = msg["from"]
        self._peer_ack_at[peer] = self.clock()
        if msg["success"]:
            # On success, last_log_index is the last entry our RPC covered.
            # Responses can arrive out of order, so match index is a
            # high-water mark: never let it regress, and never credit a
            # follower with entries beyond our own log.
            matched = min(msg["last_log_index"], self.log.last_index())
            if matched > self._match_index.get(peer, 0):
                self._match_index[peer] = matched
            self._next_index[peer] = self._match_index[peer] + 1
            self._advance_commit_index()
            self._maybe_send_timeout_now()
            if self._match_index.get(peer, 0) < self.log.last_index():
                # More entries than fit in one RPC: send the next batch
                # immediately instead of waiting for the next heartbeat.
                self._replicate_to(peer)
        else:
            # Use the follower's conflict hint to jump next_index straight
            # to the likely match point. If we have entries of the
            # conflicting term, retry just after our last such entry;
            # otherwise retry at the follower's conflict index. Fall back
            # to backing off one entry for peers that send no hint.
            conflict_index = msg.get("conflict_index") or 0
            conflict_term = msg.get("conflict_term") or 0
            if conflict_term:
                last_of_term = 0
                for index in range(self.log.last_index(), 0, -1):
                    if self.log.term_at(index) == conflict_term:
                        last_of_term = index
                        break
                next_index = last_of_term + 1 if last_of_term else conflict_index
            elif conflict_index:
                next_index = conflict_index
            else:
                next_index = self._next_index.get(peer, 1) - 1
            self._next_index[peer] = max(1, min(next_index, self.log.last_index() + 1))
            self._replicate_to(peer)
