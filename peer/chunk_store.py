"""peer/chunk_store.py  (Part 2)

Stores downloaded chunks on disk, one file per chunk.
Used by download.py (save), upload.py (read) and peer.py (list for heartbeat).
Thread safe: many download/upload threads can call it at the same time.
"""

import os
import threading

# Default folder. peer.py should call set_folder() so that several peers
# on the same laptop (different ports) do not share one folder.
_folder = os.path.join("data", "chunks")
_lock = threading.Lock()


def set_folder(path):
    """Choose where this peer keeps its chunks, e.g. data/peer1/chunks"""
    global _folder
    _folder = path
    os.makedirs(_folder, exist_ok=True)


def _path(n):
    return os.path.join(_folder, f"chunk_{n}.bin")


def has_chunk(n):
    """True if chunk n is fully saved."""
    return os.path.isfile(_path(n))


def get_chunk(n):
    """Return the bytes of chunk n, or None if we do not have it."""
    try:
        with open(_path(n), "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def save_chunk(n, data):
    """Save chunk n. Writes to a temp file first, then renames, so the upload
    side never reads a half-written chunk. Caller must check the hash BEFORE
    calling this."""
    with _lock:
        os.makedirs(_folder, exist_ok=True)
        tmp = _path(n) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, _path(n))  # atomic rename


def list_chunks():
    """Sorted list of chunk numbers we hold (temp files are ignored)."""
    if not os.path.isdir(_folder):
        return []
    return sorted(
        int(name[6:-4])
        for name in os.listdir(_folder)
        if name.startswith("chunk_") and name.endswith(".bin")
    )


# Quick self-test:  python peer/chunk_store.py
if __name__ == "__main__":
    import tempfile

    set_folder(tempfile.mkdtemp())
    assert list_chunks() == []
    assert not has_chunk(5)
    assert get_chunk(5) is None

    save_chunk(5, b"hello")
    save_chunk(2, b"world")
    assert has_chunk(5) and has_chunk(2)
    assert get_chunk(5) == b"hello"
    assert list_chunks() == [2, 5]

    save_chunk(5, b"again")          # overwrite works
    assert get_chunk(5) == b"again"
    print("chunk_store OK")