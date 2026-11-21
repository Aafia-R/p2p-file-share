import ipaddress
import socket
import threading
import time
import json

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.settings import (
    TRACKER_PORT,
    PEER_TIMEOUT,
    NUM_CHUNKS,
    ALLOW_PUBLIC_ADVERTISE,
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


# How often the tracker checks for inactive peers.
CLEANUP_INTERVAL = 1

# How long dead peers remain visible before deletion.
DEAD_PEER_RETENTION = 60

# HTTP status endpoint port.
STATUS_PORT = 9001


# peer_id -> peer information
peers = {}
peers_lock = threading.Lock()



def handle_register(conn, header):
    """Register a peer or update an existing registration."""

    peer_id = header.get("peer_id")
    port = header.get("port")
    is_seed = header.get("is_seed")

    # Validate registration information.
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

    # Choose the address that other peers will use.
    advertised = header.get("advertise_host")

    if advertised is None:
        # Backward compatibility: use the TCP connection's source IP.
        host = conn.getpeername()[0]

    else:
        try:
            if not isinstance(advertised, str):
                raise ValueError

            ip = ipaddress.ip_address(advertised)

            if ip.is_unspecified or ip.is_multicast or ip.is_link_local:
                raise ValueError

            if not ALLOW_PUBLIC_ADVERTISE and not (
                ip.is_private or ip.is_loopback
            ):
                raise ValueError

        except ValueError:
            send_message(conn, {"type": ERROR, "reason": "bad_request"})
            return

        host = str(ip)

    now = time.time()

    with peers_lock:
        peers[peer_id] = {
            "host": host,
            "port": port,
            "is_seed": is_seed,
            "chunks_held": NUM_CHUNKS if is_seed else 0,
            "last_seen": now,
            "alive": True,
            "dead_since": None,
        }

    print(f"[TRACKER] Registered {peer_id} ({host}:{port}) seed={is_seed}")

    send_message(conn, {"type": REGISTER_ACK})


def handle_heartbeat(header):
    """Update a peer's activity and the number of chunks it holds."""

    peer_id = header.get("peer_id")
    chunks_held = header.get("chunks_held")

    # Validate heartbeat information.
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

        # A dead peer becomes alive again when it sends a heartbeat.
        peers[peer_id]["alive"] = True
        peers[peer_id]["dead_since"] = None


def handle_get_peers(conn, header):
    """Return all other active peers, excluding the requester."""

    peer_id = header.get("peer_id")

    if not isinstance(peer_id, str) or not peer_id:
        send_message(conn, {"type": ERROR, "reason": "bad_request"})
        return

    with peers_lock:
        # The requester must be registered and alive.
        if peer_id not in peers or not peers[peer_id]["alive"]:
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
                if other_id != peer_id and info["alive"]
            ]

    # Send the response after releasing the lock.
    if peer_list is None:
        send_message(conn, {"type": ERROR, "reason": "unknown_peer"})
        return

    send_message(conn, {"type": PEER_LIST, "peers": peer_list})


def cleanup_peers():
    """
    Mark inactive peers as dead.
    Remove dead peers after the retention period.
    """

    now = time.time()

    with peers_lock:
        for peer_id in list(peers.keys()):
            info = peers[peer_id]
            age = now - info["last_seen"]

            # First stage: mark the peer as dead.
            if info["alive"] and age >= PEER_TIMEOUT:
                info["alive"] = False
                info["dead_since"] = now

                print(
                    f"[TRACKER] Marked {peer_id} dead "
                    f"(last seen {age:.1f}s ago)"
                )

            # Second stage: remove the peer after 60 seconds.
            elif (
                not info["alive"]
                and info["dead_since"] is not None
                and now - info["dead_since"] >= DEAD_PEER_RETENTION
            ):
                print(f"[TRACKER] Removing old dead peer {peer_id}")
                del peers[peer_id]


def cleanup_loop():
    """Continuously check for inactive peers."""

    while True:
        time.sleep(CLEANUP_INTERVAL)
        cleanup_peers()


class StatusHandler(BaseHTTPRequestHandler):
    """HTTP handler that exposes tracker status as JSON."""

    def do_GET(self):

        # Only /status is supported.
        if self.path != "/status":
            self.send_error(404, "Not Found")
            return

        # Create a snapshot of all peers.
        with peers_lock:
            peer_list = [
                {
                    "peer_id": peer_id,
                    "host": info["host"],
                    "port": info["port"],
                    "is_seed": info["is_seed"],
                    "chunks_held": info["chunks_held"],
                    "alive": info["alive"],
                }
                for peer_id, info in peers.items()
            ]

        response = json.dumps({"peers": peer_list}).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()

        self.wfile.write(response)

    def log_message(self, format, *args):
        """Disable default HTTP request logging."""
        pass


def handle_client(conn, address):
    """Handle one TCP request from one peer."""

    try:
        conn.settimeout(REQUEST_TIMEOUT)

        header, data = receive_message(conn)
        message_type = header["type"]

        # Avoid printing every heartbeat.
        if message_type != HEARTBEAT:
            print(f"[TRACKER] {message_type} from {address[0]}")

        # Tracker messages must not contain binary payloads.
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
    """Start the TCP tracker and HTTP status server."""

    # TCP server for peer communication.
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    # Accept connections from other machines.
    server.bind(("0.0.0.0", TRACKER_PORT))
    server.listen()

    # Allows Ctrl+C to work while accept() is waiting.
    server.settimeout(1)

    # HTTP server for dashboard/status requests.
    status_server = ThreadingHTTPServer(
        ("0.0.0.0", STATUS_PORT),
        StatusHandler,
    )
    status_server.daemon_threads = True

    threading.Thread(
        target=status_server.serve_forever,
        daemon=True,
    ).start()

    print(f"[TRACKER] Listening on TCP port {TRACKER_PORT}")
    print(
        f"[TRACKER] Status endpoint: "
        f"http://127.0.0.1:{STATUS_PORT}/status"
    )

    # Start background peer cleanup.
    threading.Thread(
        target=cleanup_loop,
        daemon=True,
    ).start()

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
        status_server.shutdown()
        status_server.server_close()


if __name__ == "__main__":
    start_tracker()
