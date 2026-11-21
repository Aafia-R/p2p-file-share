# peer/logger.py
# CSV event logger shared by upload and download code.
#
# Usage:
#   from peer import logger
#   logger.init_logger("peer1")                      # once, in peer.py
#   logger.log_event("CHUNK_RECEIVED", {"chunk": 7, "from": "peer2", "bytes": 262144})

import csv
import json
import os
import re
import sys
import threading
import time

LOG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")
FIELDS = ["timestamp", "peer_id", "event_type", "details"]

# Letters, digits, underscore, hyphen only. Blocks "../x", "a/b", spaces, etc.
_PEER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

_lock = threading.Lock()
_peer_id = "unknown"
_log_path = None
_warned = False


def _warn_once(msg):
    """Print a logging failure to stderr once, so a broken log never spams or crashes."""
    global _warned
    if not _warned:
        _warned = True
        print(f"[logger] WARNING: {msg}", file=sys.stderr)


def init_logger(peer_id, log_dir=LOG_DIR):
    """Set the peer id and open <log_dir>/<peer_id>.csv (header written once).

    Raises ValueError if peer_id is not a safe filename.
    I/O problems (disk full, permissions) are reported but never raised.
    """
    global _peer_id, _log_path, _warned
    peer_id = str(peer_id)
    if not _PEER_ID_RE.match(peer_id):
        raise ValueError(
            f"invalid peer_id {peer_id!r}: use 1-64 letters, digits, '_' or '-'"
        )

    with _lock:
        _peer_id = peer_id
        _log_path = os.path.join(log_dir, f"{_peer_id}.csv")
        _warned = False
        try:
            os.makedirs(log_dir, exist_ok=True)
            if not os.path.exists(_log_path) or os.path.getsize(_log_path) == 0:
                with open(_log_path, "w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow(FIELDS)
        except OSError as e:
            _warn_once(f"could not initialise log file {_log_path}: {e}")


def log_event(event_type, details=None):
    """Append one row to the CSV. Safe to call from many threads. Never raises on I/O errors."""
    if _log_path is None:
        init_logger(_peer_id)  # fallback so a missing init never crashes a transfer

    if details is None:
        details = {}
    if not isinstance(details, str):
        try:
            details = json.dumps(details, sort_keys=True)
        except (TypeError, ValueError):
            details = str(details)

    row = [f"{time.time():.3f}", _peer_id, event_type, details]

    with _lock:
        try:
            with open(_log_path, "a", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(row)
        except OSError as e:
            _warn_once(f"could not write to {_log_path}: {e}")