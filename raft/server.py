"""A tiny distributed key-value store on top of Raft.

Run three nodes in separate terminals (or one terminal each)::

    python -m raft.server --id n1 --port 5001 \\
        --peers n2=127.0.0.1:5002,n3=127.0.0.1:5003
    python -m raft.server --id n2 --port 5002 \\
        --peers n1=127.0.0.1:5001,n3=127.0.0.1:5003
    python -m raft.server --id n3 --port 5003 \\
        --peers n1=127.0.0.1:5001,n2=127.0.0.1:5002

Commands are submitted through the node's ``submit`` method, for example
from a Python REPL connected to the same process. Persistent state lives in
``<data-dir>/<node-id>.json``.
"""

import argparse
import os
import threading
import time
from typing import Any, Dict, Tuple

from .node import LEADER, RaftNode
from .storage import FileStorage
from .transport import TcpTransport


def parse_peers(spec: str) -> Dict[str, Tuple[str, int]]:
    peers: Dict[str, Tuple[str, int]] = {}
    for item in spec.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"peer entry {item!r} is not in id=host:port form")
        node_id, address = item.split("=", 1)
        node_id = node_id.strip()
        if not node_id:
            raise ValueError(f"peer entry {item!r} has an empty id")
        if node_id in peers:
            raise ValueError(f"duplicate peer id: {node_id!r}")
        address = address.strip()
        if address.startswith("["):
            # Bracketed IPv6 literal, e.g. n2=[::1]:5002. A bare IPv6
            # address is ambiguous with the port separator, so require
            # brackets instead of guessing.
            closing = address.find("]")
            if closing == -1 or not address[closing + 1:].startswith(":"):
                raise ValueError(
                    f"peer {node_id!r} address {address!r} is not [host]:port")
            host = address[1:closing]
            port_text = address[closing + 2:]
        elif ":" not in address:
            raise ValueError(f"peer {node_id!r} address {address!r} has no port")
        else:
            host, port_text = address.rsplit(":", 1)
            host = host.strip()
            if ":" in host:
                raise ValueError(
                    f"peer {node_id!r} IPv6 address must use [host]:port form")
        if not host:
            raise ValueError(f"peer {node_id!r} has an empty host")
        try:
            port = int(port_text)
        except ValueError:
            raise ValueError(
                f"peer {node_id!r} port {port_text!r} is not a number"
            ) from None
        if not (1 <= port <= 65535):
            raise ValueError(f"peer {node_id!r} port {port} is out of range")
        peers[node_id] = (host, port)
    return peers


def apply_command(state: Dict[str, Any], command: Any) -> bool:
    """Apply one committed command to the demo key-value state.

    Returns True if the command was a well-formed set. Malformed commands
    are ignored rather than raising: apply runs on the tick/reader path,
    and one bad entry must not kill the node for every later entry.
    """
    if not isinstance(command, dict) or command.get("op") != "set":
        return False
    if "key" not in command or "value" not in command:
        return False
    state[command["key"]] = command["value"]
    return True


def format_status(node_id: str, node: RaftNode) -> str:
    """Render the role from a single state read."""
    status = node.status()
    role = status["state"]
    extra = " <- LEADER" if role == LEADER else ""
    return (
        f"[{node_id}] term={status['term']} state={role.upper()} "
        f"commit={status['commit_index']} log={status['last_log_index']}{extra}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Raft node.")
    parser.add_argument("--id", required=True, help="This node's id, e.g. n1")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument(
        "--peers",
        default="",
        help="Comma-separated id=host:port entries for the other nodes",
    )
    parser.add_argument("--data-dir", default="./data")
    parser.add_argument("--election-timeout", type=float, nargs=2, default=(0.150, 0.300))
    parser.add_argument("--heartbeat", type=float, default=0.050)
    parser.add_argument(
        "--no-pre-vote",
        action="store_true",
        help="Disable the PreVote phase and elect with plain RequestVote",
    )
    args = parser.parse_args()

    peers = parse_peers(args.peers)
    if args.id in peers:
        parser.error(f"--peers must not contain this node's own id {args.id!r}")
    state: Dict[str, Any] = {}

    def apply(index: int, command: Any) -> None:
        if apply_command(state, command):
            print(f"[{args.id}] applied #{index}: {command['key']}={command['value']!r}")

    storage = FileStorage(os.path.join(args.data_dir, f"{args.id}.json"))
    transport = TcpTransport(args.id, args.host, args.port, peers)
    node = RaftNode(
        args.id,
        list(peers),
        storage,
        transport,
        apply_fn=apply,
        election_timeout=tuple(args.election_timeout),
        heartbeat_interval=args.heartbeat,
        pre_vote=not args.no_pre_vote,
    )
    transport.start(node.handle_message)

    stop = threading.Event()

    def tick_loop() -> None:
        while not stop.is_set():
            node.tick()
            time.sleep(0.005)

    thread = threading.Thread(target=tick_loop, daemon=True, name="raft-tick")
    thread.start()
    print(f"[{args.id}] listening on {args.host}:{args.port}, peers={sorted(peers)}")
    try:
        while True:
            time.sleep(1.0)
            print(format_status(args.id, node))
    except KeyboardInterrupt:
        stop.set()
        print(f"[{args.id}] shutting down")


if __name__ == "__main__":
    main()
