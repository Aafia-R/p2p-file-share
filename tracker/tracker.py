# tracker/tracker.py

import socket
import threading
import time

from common.settings import (
    TRACKER_PORT,
    PEER_TIMEOUT,
    NUM_CHUNKS,
    REQUEST_TIMEOUT,
)

from common.messages import (
    REGISTER,
    REGISTER_ACK,
    HEARTBEAT,
    GET_PEERS,
    PEER_LIST,
    ERROR,
    receive_message,
    send_message,
)

# How often we check for dead peers (seconds).
CLEANUP_INTERVAL = 1

# peer_id -> {host, port, is_seed, chunks_held, last_seen}
peers = {}
peers_lock = threading.Lock()


def handle_register(conn, header):
    """Register a peer (or update it if it registers again)."""

    peer_id = header.get("peer_id")
    port = header.get("port")
    is_seed = header.get("is_seed")

    if (
        not isinstance(peer_id, str)
        or not peer_id
        or isinstance(port, bool)
        or not isinstance(port, int)
        or not 1 <= port <= 65535
        or not isinstance(is_seed, bool)
    ):
        send_message(conn, {"type": ERROR, "reason": "bad_request"})
        return

    # Host comes from the socket, peers never send their own.
    host = conn.getpeername()[0]

    with peers_lock:
        peers[peer_id] = {
            "host": host,
            "port": port,
            "is_seed": is_seed,
            "chunks_held": NUM_CHUNKS if is_seed else 0,
            "last_seen": time.time(),
        }

    print(f"[TRACKER] Registered {peer_id} ({host}:{port}) seed={is_seed}")
    send_message(conn, {"type": REGISTER_ACK})


def handle_heartbeat(header):
    """Update last_seen and chunks_held. One-way, no reply."""

    peer_id = header.get("peer_id")
    chunks_held = header.get("chunks_held")
    # debugging line
    print(
    f"[TRACKER] DEBUG heartbeat: "
    f"peer_id={peer_id!r}, chunks_held={chunks_held!r}, "
    f"NUM_CHUNKS={NUM_CHUNKS}"
    )

    if (
        not isinstance(peer_id, str)
        or not peer_id
        or isinstance(chunks_held, bool)
        or not isinstance(chunks_held, int)
        or not 0 <= chunks_held <= NUM_CHUNKS
    ):
        return

    with peers_lock:
        if peer_id not in peers:
            return
        peers[peer_id]["chunks_held"] = chunks_held
        peers[peer_id]["last_seen"] = time.time()
        print(f"[TRACKER] Heartbeat received from {peer_id}") 


def handle_get_peers(conn, header):
    """Reply with all other registered peers."""

    peer_id = header.get("peer_id")

    if not isinstance(peer_id, str) or not peer_id:
        send_message(conn, {"type": ERROR, "reason": "bad_request"})
        return

    with peers_lock:
        if peer_id not in peers:
            peer_list = None
        else:
            peer_list = [
                {
                    "peer_id": other_id,
                    "host": info["host"],
                    "port": info["port"],
                    "chunks_held": info["chunks_held"],
                }
                for other_id, info in peers.items()
                if other_id != peer_id
            ]

    # Send after releasing the lock so a slow peer can't block everyone.
    if peer_list is None:
        send_message(conn, {"type": ERROR, "reason": "unknown_peer"})
        return

    send_message(conn, {"type": PEER_LIST, "peers": peer_list})


def cleanup_peers():
    """Remove peers that missed too many heartbeats."""

    now = time.time()

    with peers_lock:
        expired = [
            peer_id
            for peer_id, info in peers.items()
            if now - info["last_seen"] >= PEER_TIMEOUT
        ]
        for peer_id in expired:
            age = now - peers[peer_id]["last_seen"]
            print(f"[TRACKER] Removing {peer_id}, last seen {age:.1f}s ago")
            del peers[peer_id]


def cleanup_loop():
    while True:
        time.sleep(CLEANUP_INTERVAL)
        cleanup_peers()


def handle_client(conn, address):
    """Handle one request from one connection."""

    try:
        # Don't let a silent connection hold this thread forever.
        conn.settimeout(REQUEST_TIMEOUT)

        header, data = receive_message(conn)
        message_type = header["type"]

        # Heartbeats are too frequent to print.
        if message_type != HEARTBEAT:
            print(f"[TRACKER] {message_type} from {address[0]}")

        # Tracker messages never carry binary data.
        if data:
            send_message(conn, {"type": ERROR, "reason": "bad_request"})
            return

        if message_type == REGISTER:
            handle_register(conn, header)
        elif message_type == HEARTBEAT:
            handle_heartbeat(header)
        elif message_type == GET_PEERS:
            handle_get_peers(conn, header)
        else:
            send_message(conn, {"type": ERROR, "reason": "bad_request"})

    except (ConnectionError, socket.timeout, ValueError, OSError) as error:
        print(f"[TRACKER] Error from {address[0]}: {error}")

    finally:
        conn.close()


def start_tracker():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    # 0.0.0.0 = accept connections from other laptops/containers.
    server.bind(("0.0.0.0", TRACKER_PORT))
    server.listen()

    # Timeout on accept so Ctrl+C works on Windows.
    server.settimeout(1)

    print(f"[TRACKER] Listening on port {TRACKER_PORT}")

    threading.Thread(target=cleanup_loop, daemon=True).start()

    try:
        while True:
            try:
                conn, address = server.accept()
            except socket.timeout:
                continue

            threading.Thread(
                target=handle_client,
                args=(conn, address),
                daemon=True,
            ).start()

    except KeyboardInterrupt:
        print("\n[TRACKER] Shutting down...")

    finally:
        server.close()


if __name__ == "__main__":
    start_tracker()