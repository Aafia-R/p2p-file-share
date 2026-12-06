
# ============================================================
# MESSAGE CONTRACT
#
# Tracker connections (REGISTER, HEARTBEAT, GET_PEERS) carry
# exactly one request and, where defined, one response, then
# close.
#
# Peer <-> peer connections may carry SEVERAL requests, one
# after another: the next request is sent only after the
# previous reply has been completely received. The downloader
# keeps one connection per worker for REQUEST_CHUNK. HAVE and
# GET_MANIFEST are still sent on their own connection. The
# server closes a connection that has been idle for 10 seconds,
# and some peers close after every reply. Before reusing a
# connection the client checks it without waiting: closed on
# purpose (FIN) -> open a new one, not a failure; reset (RST,
# e.g. a crashed peer) -> a failure at once. A request answered
# by a polite close before any reply byte (a race with the
# idle timeout) is repeated once on a new connection. After a
# timeout, a connection error, a malformed message or an
# unexpected reply, the client closes the connection and uses
# a new one.
#
# Every message has:
#   "type"        - message type (e.g. REGISTER, CHUNK).
#   "data_length" - binary payload length, added automatically
#                   by send_message().
#
# ------------------------------------------------------------
# PEER <-> TRACKER
# ------------------------------------------------------------
#
# REGISTER:
#   Required fields:
#       peer_id: string
#       port: integer
#       is_seed: boolean
#
#   Optional fields:
#       advertise_host: string (IPv4 or IPv6 address)
#
#   The tracker uses advertise_host when provided and valid.
#   Otherwise, it uses the connection's source IP address.
#
# HEARTBEAT     {peer_id, chunks_held}
#               -> No reply (one-way message).
#
#               chunks_held is the number of chunks currently
#               held by the peer, not a list of chunk IDs.
#
# GET_PEERS     {peer_id}
#               -> PEER_LIST {
#                    peers: [
#                      {peer_id, host, port, chunks_held}
#                    ]
#                  }
#
#               The list excludes the requesting peer.
#
# ------------------------------------------------------------
# PEER <-> PEER
# ------------------------------------------------------------
#
# GET_MANIFEST  {}
#               -> MANIFEST {} + manifest JSON bytes in data.
#
# HAVE          {} (request)
#               -> HAVE {chunks: [0, 1, 5, ...]} (reply).
#
#               The downloader polls each peer every 2 seconds.
#               No unsolicited chunk-availability announcements.
#
# REQUEST_CHUNK {chunk_id}
#               -> CHUNK {chunk_id} + chunk bytes in data.
#               -> Or ERROR {reason: "not_found"}.
#
# ------------------------------------------------------------
# GENERAL
# ------------------------------------------------------------
#
# Any request that expects a response may receive:
#   ERROR {reason}
#
# Standardized ERROR reasons:
#   "not_found"    - requested chunk or manifest is not held.
#   "bad_request"  - required fields are missing or invalid.
#   "unknown_peer" - tracker does not know this peer_id.
#
# "unknown_peer" applies to GET_PEERS, not HEARTBEAT,
# because HEARTBEAT does not receive a response.
#
# The downloader verifies chunk hashes using the manifest.
# The CHUNK response does not contain a hash.
#
# ============================================================

# --------------------------------------------------
# Tracker HTTP Status API
# --------------------------------------------------
#
# GET http://<tracker_host>:9001/status
#
# Returns JSON containing all registered peers,
# including alive and dead peers.
#
# Response:
# {
#     "peers": [
#         {
#             "peer_id": "peer1",
#             "host": "127.0.0.1",
#             "port": 9101,
#             "is_seed": True,
#             "chunks_held": 256,
#             "alive": True
#         }
#     ]
# }
#
# Peer status:
# - alive = True: peer is active.
# - alive = False: peer missed heartbeats and is considered dead.
#
# Dead peers remain visible for 60 seconds after being
# marked dead, then are removed from the tracker.
#
# A heartbeat from a dead peer marks it alive again.
#
# GET_PEERS returns only alive peers.
# The HTTP /status endpoint returns both alive and dead peers.
#
# CORS is enabled for dashboard access from another origin.


import json
import struct

from common.settings import BUFFER_SIZE, CHUNK_SIZE


# ============================================================
# Message Types: Peer <-> Tracker
# ============================================================

REGISTER = "REGISTER"
REGISTER_ACK = "REGISTER_ACK"
HEARTBEAT = "HEARTBEAT"
GET_PEERS = "GET_PEERS"
PEER_LIST = "PEER_LIST"


# ============================================================
# Message Types: Peer <-> Peer
# ============================================================

HAVE = "HAVE"
GET_MANIFEST = "GET_MANIFEST"
MANIFEST = "MANIFEST"
REQUEST_CHUNK = "REQUEST_CHUNK"
CHUNK = "CHUNK"


# ============================================================
# General Message Types
# ============================================================

ERROR = "ERROR"


# ============================================================
# Message Size Limits
# ============================================================

MAX_HEADER_SIZE = 1024 * 1024  # 1 MiB
MAX_DATA_SIZE = 4 * CHUNK_SIZE  # 1 MiB (4 x 256 KiB)


# ============================================================
# Internal Helper
# ============================================================

def _receive_exact(sock, size):
    """Receive exactly size bytes, handling partial TCP reads."""

    received = bytearray()

    while len(received) < size:
        remaining = size - len(received)

        chunk = sock.recv(min(BUFFER_SIZE, remaining))

        if not chunk:
            raise ConnectionError(
                "Connection closed before the complete message was received"
            )

        received.extend(chunk)

    return bytes(received)


# ============================================================
# Send Message
# ============================================================

def send_message(sock, header, data=b""):
    """
    Send a message containing:
        1. A 4-byte header-length prefix
        2. A JSON header
        3. An optional binary payload
    """

    if not isinstance(header, dict):
        raise TypeError("header must be a dictionary")

    if "type" not in header:
        raise ValueError("header must contain a 'type' field")

    if not isinstance(header["type"], str) or not header["type"]:
        raise ValueError("header 'type' must be a non-empty string")

    if data is None:
        data = b""

    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError("data must be bytes-like")

    payload = bytes(data)

    if len(payload) > MAX_DATA_SIZE:
        raise ValueError("Payload exceeds maximum allowed size")

    # Copy the header to avoid modifying the caller's dictionary.
    message_header = header.copy()

    # Calculate payload length automatically.
    message_header["data_length"] = len(payload)

    try:
        header_bytes = json.dumps(message_header).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ValueError("Header cannot be JSON-encoded") from error

    if not header_bytes or len(header_bytes) > MAX_HEADER_SIZE:
        raise ValueError("Invalid or oversized message header")

    # Encode header length as a 4-byte unsigned integer.
    # ! means network byte order (big-endian).
    length_prefix = struct.pack("!I", len(header_bytes))

    # Send the complete frame.
    sock.sendall(length_prefix + header_bytes + payload)


# ============================================================
# Receive Message
# ============================================================

def receive_message(sock):
    """
    Receive one complete message.

    Returns:
        (header, data)

    header: Dictionary containing message metadata.
    data: Binary payload, or b"" if no payload exists.
    """

    # Step 1: Read the 4-byte header-length prefix.
    length_prefix = _receive_exact(sock, 4)

    header_length = struct.unpack("!I", length_prefix)[0]

    if header_length == 0 or header_length > MAX_HEADER_SIZE:
        raise ValueError("Invalid message header length")

    # Step 2: Read the complete JSON header.
    header_bytes = _receive_exact(sock, header_length)

    try:
        header = json.loads(header_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Received an invalid JSON header") from error

    if not isinstance(header, dict):
        raise ValueError("Message header must be a JSON object")

    if "type" not in header:
        raise ValueError("Received header is missing 'type'")

    if not isinstance(header["type"], str) or not header["type"]:
        raise ValueError("Received header has an invalid 'type'")

    # Step 3: Validate the declared payload length.
    data_length = header.get("data_length", 0)

    if (
        isinstance(data_length, bool)
        or not isinstance(data_length, int)
        or data_length < 0
    ):
        raise ValueError("Invalid data_length in message header")

    if data_length > MAX_DATA_SIZE:
        raise ValueError("Payload exceeds maximum allowed size")

    # Step 4: Receive the complete binary payload.
    if data_length > 0:
        data = _receive_exact(sock, data_length)
    else:
        data = b""

    return header, data
