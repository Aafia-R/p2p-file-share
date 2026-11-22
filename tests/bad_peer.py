
import argparse
import ipaddress
import os
import random
import socket
import socketserver
import threading
from pathlib import Path

from common.settings import (
    TRACKER_HOST,
    TRACKER_PORT,
    FILE_NAME,
    CHUNK_SIZE,
    NUM_CHUNKS,
    HEARTBEAT_INTERVAL,
    REQUEST_TIMEOUT,
)

from common.messages import (
    REGISTER,
    REGISTER_ACK,
    HEARTBEAT,
    GET_MANIFEST,
    MANIFEST,
    HAVE,
    REQUEST_CHUNK,
    CHUNK,
    ERROR,
    send_message,
    receive_message,
)


# --------------------------------------------------
# Paths and Runtime State
# --------------------------------------------------

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"

FILE_PATH = DATA_DIR / FILE_NAME
MANIFEST_PATH = DATA_DIR / "manifest.json"

PEER_ID = "bad_peer"
PEER_PORT = 9103

# LAN IP other peers should use to reach this peer (REGISTER advertise_host).
# None: not sent, and the tracker uses the connection's source address, which
# is NOT reachable from other laptops when the tracker runs in Docker.
ADVERTISE_HOST = None

CORRUPT_SET = set()

stop_event = threading.Event()


# --------------------------------------------------
# Command-Line Arguments
# --------------------------------------------------

def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Peer that deliberately corrupts selected chunks."
    )

    parser.add_argument("--id", default="bad_peer")
    parser.add_argument("--port", type=int, default=9103)

    parser.add_argument(
        "--advertise-host",
        default=(os.environ.get("PEER_HOST") or "").strip() or None,
        help="IP address other peers use to reach this peer "
             "(default: the PEER_HOST environment variable; not sent if unset)."
    )

    parser.add_argument(
        "--corrupt-rate",
        type=float,
        default=0.2,
        help="Fraction of chunks to corrupt (1.0 = all)."
    )

    parser.add_argument("--seed", type=int, default=42)

    args = parser.parse_args(argv)

    if args.advertise_host is not None:
        try:
            args.advertise_host = str(ipaddress.ip_address(args.advertise_host.strip()))
        except ValueError:
            parser.error(
                f"--advertise-host / PEER_HOST {args.advertise_host!r} "
                "is not a valid IP address"
            )

    if not 0 <= args.corrupt_rate <= 1:
        parser.error("--corrupt-rate must be between 0.0 and 1.0")

    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")

    if not args.id.strip():
        parser.error("--id cannot be empty")

    return args


# --------------------------------------------------
# Tracker Communication
# --------------------------------------------------

def register_with_tracker():
    message = {
        "type": REGISTER,
        "peer_id": PEER_ID,
        "port": PEER_PORT,
        "is_seed": True,
    }

    # Sent only when configured, exactly like peer.py.
    if ADVERTISE_HOST:
        message["advertise_host"] = ADVERTISE_HOST

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(REQUEST_TIMEOUT)
            sock.connect((TRACKER_HOST, TRACKER_PORT))

            send_message(sock, message)

            response, _ = receive_message(sock)

            if response.get("type") != REGISTER_ACK:
                hint = ""
                if response.get("reason") == "bad_request" and ADVERTISE_HOST:
                    hint = (f" (advertised address {ADVERTISE_HOST} was refused; "
                            f"use this laptop's private LAN IP)")
                raise RuntimeError(
                    f"Registration rejected: {response}{hint}"
                )

        print(f"[BAD PEER] Registered as seed: {PEER_ID}")

    except OSError as error:
        raise RuntimeError(
            f"Could not contact tracker at "
            f"{TRACKER_HOST}:{TRACKER_PORT}. "
            f"Start the tracker first. Details: {error}"
        ) from error


def heartbeat_loop():
    while not stop_event.wait(HEARTBEAT_INTERVAL):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(REQUEST_TIMEOUT)
                sock.connect((TRACKER_HOST, TRACKER_PORT))

                send_message(sock, {
                    "type": HEARTBEAT,
                    "peer_id": PEER_ID,
                    "chunks_held": NUM_CHUNKS,
                })

        except OSError as error:
            print(f"[BAD PEER] Heartbeat failed: {error}")


# --------------------------------------------------
# Chunk Handling
# --------------------------------------------------

def get_chunk(chunk_id):
    if (
        not isinstance(chunk_id, int)
        or isinstance(chunk_id, bool)
        or not 0 <= chunk_id < NUM_CHUNKS
    ):
        return None

    offset = chunk_id * CHUNK_SIZE

    with open(FILE_PATH, "rb") as file:
        file.seek(offset)
        chunk = bytearray(file.read(CHUNK_SIZE))

    if len(chunk) != CHUNK_SIZE:
        return None

    # Corrupt only selected chunks.
    if chunk_id in CORRUPT_SET:
        chunk[0] ^= 0x01
        print(f"[BAD PEER] Sending CORRUPTED chunk {chunk_id}")
    else:
        print(f"[BAD PEER] Sending clean chunk {chunk_id}")

    return bytes(chunk)


# --------------------------------------------------
# Peer Request Handler
# --------------------------------------------------

class BadPeerHandler(socketserver.BaseRequestHandler):

    def handle(self):
        self.request.settimeout(REQUEST_TIMEOUT)

        try:
            header, data = receive_message(self.request)

            message_type = header.get("type")

            # Return manifest
            if message_type == GET_MANIFEST:
                with open(MANIFEST_PATH, "rb") as file:
                    manifest_data = file.read()

                send_message(
                    self.request,
                    {"type": MANIFEST},
                    manifest_data
                )

            # Report available chunks
            elif message_type == HAVE:
                send_message(
                    self.request,
                    {
                        "type": HAVE,
                        "chunks": list(range(NUM_CHUNKS)),
                    }
                )

            # Return requested chunk
            elif message_type == REQUEST_CHUNK:
                chunk_id = header.get("chunk_id")

                chunk = get_chunk(chunk_id)

                if chunk is None:
                    send_message(
                        self.request,
                        {
                            "type": ERROR,
                            "reason": "not_found",
                        }
                    )
                    return

                send_message(
                    self.request,
                    {
                        "type": CHUNK,
                        "chunk_id": chunk_id,
                    },
                    chunk
                )

            else:
                send_message(
                    self.request,
                    {
                        "type": ERROR,
                        "reason": "bad_request",
                    }
                )

        except (OSError, ConnectionError, ValueError) as error:
            print(f"[BAD PEER] Request error: {error}")


# --------------------------------------------------
# Server
# --------------------------------------------------

class BadPeerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


# --------------------------------------------------
# Main
# --------------------------------------------------

def main():
    global PEER_ID, PEER_PORT, CORRUPT_SET, ADVERTISE_HOST

    args = parse_args()

    PEER_ID = args.id
    PEER_PORT = args.port
    ADVERTISE_HOST = args.advertise_host

    if not FILE_PATH.exists():
        raise FileNotFoundError(
            f"Missing test file: {FILE_PATH}. "
            "Generate it first."
        )

    if not MANIFEST_PATH.exists():
        raise FileNotFoundError(
            f"Missing manifest: {MANIFEST_PATH}. "
            "Generate it first."
        )

    # Choose corrupt chunks once, deterministically.
    rng = random.Random(args.seed)

    corrupt_count = int(NUM_CHUNKS * args.corrupt_rate)

    CORRUPT_SET = set(
        rng.sample(range(NUM_CHUNKS), corrupt_count)
    )

    server = BadPeerServer(
        ("0.0.0.0", PEER_PORT),
        BadPeerHandler
    )

    print("\n========== BAD PEER ==========")
    print(f"Peer ID:       {PEER_ID}")
    print(f"Port:          {PEER_PORT}")
    print(f"Advertised IP: {ADVERTISE_HOST or 'not set (tracker uses the connection source address)'}")
    print(f"Corrupt rate:  {args.corrupt_rate:.0%}")
    print(f"Random seed:   {args.seed}")
    print(f"Corrupt chunks ({len(CORRUPT_SET)}): {sorted(CORRUPT_SET)}")

    try:
        register_with_tracker()

        heartbeat_thread = threading.Thread(
            target=heartbeat_loop,
            daemon=True
        )
        heartbeat_thread.start()

        print(f"\n[BAD PEER] Listening on port {PEER_PORT}")
        print("[BAD PEER] Ready to receive requests")
        print("[BAD PEER] Press Ctrl+C to stop\n")

        server.serve_forever()

    except KeyboardInterrupt:
        print("\n[BAD PEER] Shutting down...")

    finally:
        stop_event.set()
        server.server_close()
        print("[BAD PEER] Stopped")


if __name__ == "__main__":
    main()
