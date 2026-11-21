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
import threading
import time

LOG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")
FIELDS = ["timestamp", "peer_id", "event_type", "details"]

_lock = threading.Lock()
_peer_id = "unknown"
_log_path = None


def init_logger(peer_id, log_dir=LOG_DIR):
    """Set the peer id and open logs/<peer_id>.csv (header written once)."""
    global _peer_id, _log_path
    with _lock:
        _peer_id = str(peer_id)
        os.makedirs(log_dir, exist_ok=True)
        _log_path = os.path.join(log_dir, f"{_peer_id}.csv")
        if not os.path.exists(_log_path) or os.path.getsize(_log_path) == 0:
            with open(_log_path, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(FIELDS)


def log_event(event_type, details=None):
    """Append one row to the CSV. Safe to call from many threads."""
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
        with open(_log_path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)