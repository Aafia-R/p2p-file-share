
# common/settings.py

import os

# --- Network ---
TRACKER_HOST = os.environ.get("TRACKER_HOST", "127.0.0.1")
TRACKER_PORT = int(os.environ.get("TRACKER_PORT", 9000))

PEER_PORTS = [9101, 9102]

# --- File and chunks ---
FILE_NAME = "testfile.bin"
FILE_SIZE = 64 * 1024 * 1024  # 64 MiB
CHUNK_SIZE = 256 * 1024       # 256 KiB
NUM_CHUNKS = FILE_SIZE // CHUNK_SIZE  # 256 chunks
HASH_ALGO = "sha256"

# --- Swarm ---
NUM_PEERS = 5  # 1 seeder + 4 downloaders

# --- Timing ---
HEARTBEAT_INTERVAL = 5
MISSED_HEARTBEATS = 3
PEER_TIMEOUT = HEARTBEAT_INTERVAL * MISSED_HEARTBEATS  # 15 seconds

REQUEST_TIMEOUT = 3
HAVE_REFRESH_INTERVAL = 2
MAX_PENDING_PER_PEER = 2

# --- Transfer ---
BUFFER_SIZE = 64 * 1024  # 64 KiB

# Three attempts total per chunk, including the initial attempt.
# Timeouts and hash-verification failures both count.
MAX_RETRIES = 3

# --- Experiments ---
NETEM_DELAY_MS = [50, 100]
NETEM_LOSS_PERCENT = [1, 5]

# Allow peers to advertise public IP addresses.
# False = only private/loopback addresses are accepted.
ALLOW_PUBLIC_ADVERTISE = False