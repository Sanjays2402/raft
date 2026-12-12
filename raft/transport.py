"""Message transports for Raft RPCs.

A transport only needs one method, ``send(target_id, message)``, where
``message`` is a JSON-serializable dict. Inbound messages are handed to a
handler callable registered by the host.
"""

import copy
import json
import socket
import struct
import threading
from abc import ABC, abstractmethod
from collections import deque
from typing import Any, Callable, Dict, Optional, Set, Tuple


class Transport(ABC):
    @abstractmethod
    def send(self, target_id: str, message: Dict[str, Any]) -> None:
        """Deliver ``message`` to ``target_id`` (best effort)."""


Handler = Callable[[Dict[str, Any]], Optional[Dict[str, Any]]]


class LocalTransport(Transport):
    """In-process transport for tests and embedding.

    Sends are queued and delivered by :meth:`drain`, so there is no
    re-entrant dispatch: a full drain processes messages breadth-first until
    the queue is empty. Partitions can be simulated with :meth:`partition`
    and undone with :meth:`heal`.
    """

    def __init__(self) -> None:
        self._handlers: Dict[str, Handler] = {}
        self._queue: deque = deque()
        self._isolated: Set[str] = set()

    def register(self, node_id: str, handler: Handler) -> None:
        self._handlers[node_id] = handler

    def unregister(self, node_id: str) -> None:
        """Remove a handler and drop its queued inbound messages."""
        self._handlers.pop(node_id, None)
        self._queue = deque(
            (t, m) for t, m in self._queue if t != node_id
        )

    def partition(self, node_id: str) -> None:
        """Drop every message to or from ``node_id``."""
        self._isolated.add(node_id)

    def heal(self, node_id: str) -> None:
        self._isolated.discard(node_id)

    def _dropped(self, sender: Optional[str], target: str) -> bool:
        return target in self._isolated or (
            sender is not None and sender in self._isolated
        )

    def send(self, target_id: str, message: Dict[str, Any]) -> None:
        if self._dropped(message.get("from"), target_id):
            return
        # Copy on send and on delivery, like a real wire would serialize:
        # a sender mutating its dict afterwards (or a handler mutating the
        # received one) must not rewrite messages still in flight.
        self._queue.append((target_id, copy.deepcopy(message)))

    def drain(self) -> None:
        while self._queue:
            target_id, message = self._queue.popleft()
            if self._dropped(message.get("from"), target_id):
                continue
            handler = self._handlers.get(target_id)
            if handler is None:
                continue
            response = handler(copy.deepcopy(message))
            if response is not None:
                sender = message.get("from")
                if sender is not None and not self._dropped(target_id, sender):
                    self._queue.append((sender, response))

    @property
    def pending(self) -> int:
        return len(self._queue)


# Upper bound on one RPC frame. Without it, a peer (or anything that can
# reach the port) can announce a 4 GiB frame and make the reader buffer
# unboundedly while waiting for bytes that never arrive.
MAX_FRAME_BYTES = 16 * 1024 * 1024


def _frame(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def _read_frame(conn: socket.socket) -> Optional[bytes]:
    header = b""
    while len(header) < 4:
        chunk = conn.recv(4 - len(header))
        if not chunk:
            return None
        header += chunk
    (length,) = struct.unpack(">I", header)
    if length > MAX_FRAME_BYTES:
        return None
    payload = b""
    while len(payload) < length:
        chunk = conn.recv(length - len(payload))
        if not chunk:
            return None
        payload += chunk
    return payload


class _Conn:
    """One socket plus a lock serializing frame writes from any thread."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self._send_lock = threading.Lock()

    def send_frame(self, payload: bytes) -> None:
        with self._send_lock:
            self.sock.sendall(_frame(payload))

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


class TcpTransport(Transport):
    """TCP transport: length-prefixed JSON frames over persistent connections.

    Connections are bidirectional: every socket, whether accepted inbound or
    dialed outbound, gets a reader thread that dispatches inbound frames to
    the registered handler and writes the handler's response back on the same
    socket. A node dials each peer lazily on first send; the peer's listener
    accepts it, so under normal operation each pair ends up with two
    connections and delivery works even if only one side has dialed.
    Duplicate deliveries are harmless: Raft RPCs are idempotent.
    """

    def __init__(
        self,
        node_id: str,
        host: str,
        port: int,
        peers: Dict[str, Tuple[str, int]],
    ) -> None:
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = dict(peers)
        self._handler: Optional[Handler] = None
        self._outbound: Dict[str, _Conn] = {}
        self._inbound: Set[_Conn] = set()
        self._lock = threading.Lock()
        self._started = False
        self._closed = False
        self._server: Optional[socket.socket] = None

    def start(self, handler: Handler) -> None:
        self._handler = handler
        if self._started:
            return
        self._started = True
        thread = threading.Thread(target=self._serve, daemon=True, name="raft-tcp")
        thread.start()

    # -- inbound ------------------------------------------------------

    def _serve(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(16)
        self._server = server
        while not self._closed:
            try:
                sock, _ = server.accept()
            except OSError:
                return  # listener closed by close()
            conn = _Conn(sock)
            with self._lock:
                self._inbound.add(conn)
            self._spawn_reader(conn)

    def close(self) -> None:
        """Stop listening and close every connection. Idempotent."""
        self._closed = True
        if self._server is not None:
            try:
                self._server.close()
            except OSError:
                pass
            self._server = None
        with self._lock:
            conns = list(self._outbound.values()) + list(self._inbound)
            self._outbound.clear()
            self._inbound.clear()
        for conn in conns:
            conn.close()

    def _spawn_reader(self, conn: _Conn) -> None:
        thread = threading.Thread(
            target=self._read_loop, args=(conn,), daemon=True
        )
        thread.start()

    def _read_loop(self, conn: _Conn) -> None:
        try:
            while True:
                payload = _read_frame(conn.sock)
                if payload is None:
                    return
                try:
                    message = json.loads(payload.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    return  # malformed frame: drop the connection, keep serving
                if not isinstance(message, dict):
                    return
                try:
                    response = self._handler(message) if self._handler else None
                except Exception:
                    # A handler bug must not kill the connection silently
                    # for every later message; drop this one and continue.
                    continue
                if response is not None:
                    conn.send_frame(json.dumps(response).encode("utf-8"))
        except OSError:
            return
        finally:
            with self._lock:
                self._inbound.discard(conn)
            conn.close()

    # -- outbound -----------------------------------------------------

    def _get_conn(self, target_id: str) -> _Conn:
        with self._lock:
            conn = self._outbound.get(target_id)
        if conn is not None:
            return conn
        host, port = self.peers[target_id]
        sock = socket.create_connection((host, port), timeout=2.0)
        # create_connection leaves the 2s timeout on the socket; a Raft
        # connection is long-lived and mostly idle between heartbeats, so
        # restore blocking mode or the reader dies after 2 idle seconds.
        sock.settimeout(None)
        conn = _Conn(sock)
        with self._lock:
            existing = self._outbound.get(target_id)
            if existing is not None:
                conn.close()  # another thread dialed first; drop the spare
                return existing
            self._outbound[target_id] = conn
        self._spawn_reader(conn)
        return conn

    def _drop_conn(self, target_id: str) -> None:
        with self._lock:
            conn = self._outbound.pop(target_id, None)
        if conn is not None:
            conn.close()

    def send(self, target_id: str, message: Dict[str, Any]) -> None:
        if self._closed or target_id not in self.peers or target_id == self.node_id:
            return
        try:
            conn = self._get_conn(target_id)
            conn.send_frame(json.dumps(message).encode("utf-8"))
        except OSError:
            self._drop_conn(target_id)
