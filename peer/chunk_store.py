"""peer/chunk_store.py  (Part 2)

Stores chunks on disk, one file per chunk: <folder>/chunk_<n>.bin
Used by download.py (save), upload.py (read) and peer.py (set_folder,
import_file for the seeder, list_chunks for the heartbeat).
Thread safe: many download/upload threads can call it at the same time.

Chunk ids are integers 0 .. NUM_CHUNKS-1.
"""

import os
import threading

from common.settings import NUM_CHUNKS

# Default folder. peer.py must call set_folder() so that every peer instance
# (different ports on one laptop) gets its own folder, e.g. data/peer1/chunks
_folder = os.path.join("data", "chunks")
_lock = threading.Lock()


def set_folder(path):
    """Choose where this peer keeps its chunks."""
    global _folder
    _folder = path
    os.makedirs(_folder, exist_ok=True)


def _valid(n):
    # bool is a subclass of int in Python, so reject it explicitly
    return isinstance(n, int) and not isinstance(n, bool) and 0 <= n < NUM_CHUNKS


def _path(n):
    return os.path.join(_folder, f"chunk_{n}.bin")


def has_chunk(n):
    """True if chunk n is fully saved. False for invalid ids."""
    return _valid(n) and os.path.isfile(_path(n))


def get_chunk(n):
    """Bytes of chunk n, or None if invalid id or we do not have it."""
    if not _valid(n):
        return None
    try:
        with open(_path(n), "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def save_chunk(n, data):
    """Save chunk n (caller must check the hash BEFORE calling this).

    Returns True if saved, False if we already had it (never overwritten, so
    a reader on Windows can never block a save). Raises ValueError for an
    invalid chunk id.
    """
    if not _valid(n):
        raise ValueError(f"invalid chunk id: {n!r} (must be 0..{NUM_CHUNKS - 1})")
    with _lock:
        if os.path.isfile(_path(n)):
            return False
        os.makedirs(_folder, exist_ok=True)
        tmp = _path(n) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, _path(n))  # target does not exist, so this is safe
        return True


def list_chunks():
    """Sorted list of chunk ids we hold. Temp files, malformed names and
    out-of-range ids are ignored."""
    if not os.path.isdir(_folder):
        return []
    found = []
    for name in os.listdir(_folder):
        if name.startswith("chunk_") and name.endswith(".bin"):
            num = name[6:-4]
            if num.isascii() and num.isdigit() and int(num) < NUM_CHUNKS:
                found.append(int(num))
    return sorted(found)


def import_file(path, chunk_size):
    """Seeder start-up: split a complete file (e.g. data/testfile.bin) into
    chunk files. Chunks we already have are skipped, so it is safe to call on
    every start. Returns the number of chunks in the file. Raises ValueError
    if the file needs more than NUM_CHUNKS chunks."""
    count = 0
    with open(path, "rb") as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            save_chunk(count, data)
            count += 1
    return count


def assemble(out_path):
    """Join all chunks into one file at out_path. Raises ValueError if some
    chunks are missing. Writes to a temp file first, then renames."""
    have = set(list_chunks())
    missing = [n for n in range(NUM_CHUNKS) if n not in have]
    if missing:
        raise ValueError(f"cannot assemble, {len(missing)} chunks missing, "
                         f"first few: {missing[:5]}")
    folder = os.path.dirname(out_path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "wb") as out:
        for n in range(NUM_CHUNKS):
            out.write(get_chunk(n))
    os.replace(tmp, out_path)


# ---------------------------------------------------------------- self-test
# Run from the repo root:  python -m peer.chunk_store
if __name__ == "__main__":
    import tempfile

    def fresh():
        set_folder(tempfile.mkdtemp())

    # basics
    fresh()
    assert list_chunks() == []
    assert not has_chunk(5) and get_chunk(5) is None
    assert save_chunk(5, b"hello") is True
    assert save_chunk(2, b"world") is True
    assert has_chunk(5) and get_chunk(5) == b"hello"
    assert list_chunks() == [2, 5]

    # existing chunk is skipped, not overwritten
    assert save_chunk(5, b"again") is False
    assert get_chunk(5) == b"hello"

    # invalid ids (including booleans)
    for bad in (-1, NUM_CHUNKS, 10 ** 9, True, False, "3", 1.0, None):
        assert has_chunk(bad) is False, bad
        assert get_chunk(bad) is None, bad
        try:
            save_chunk(bad, b"x")
            raise AssertionError(f"save_chunk accepted {bad!r}")
        except ValueError:
            pass
    assert list_chunks() == [2, 5]

    # malformed / temp / out-of-range filenames are skipped
    for junk in ("chunk_abc.bin", "chunk_.bin", "chunk_-1.bin", "chunk_1.5.bin",
                 f"chunk_{NUM_CHUNKS}.bin", "chunk_7.bin.tmp", "notes.txt"):
        with open(os.path.join(_folder, junk), "wb") as f:
            f.write(b"junk")
    assert list_chunks() == [2, 5]

    # import_file + assemble round trip (NUM_CHUNKS chunks of 10 bytes)
    fresh()
    original = bytes(range(256)) * 10
    original = (original * ((NUM_CHUNKS * 10) // len(original) + 1))[:NUM_CHUNKS * 10]
    src = os.path.join(tempfile.mkdtemp(), "testfile.bin")
    with open(src, "wb") as f:
        f.write(original)
    assert import_file(src, 10) == NUM_CHUNKS
    assert list_chunks() == list(range(NUM_CHUNKS))
    assert import_file(src, 10) == NUM_CHUNKS      # second call is harmless
    out = os.path.join(tempfile.mkdtemp(), "sub", "out.bin")
    assemble(out)
    with open(out, "rb") as f:
        assert f.read() == original

    # assemble with a missing chunk
    fresh()
    save_chunk(0, b"a")
    try:
        assemble(os.path.join(tempfile.mkdtemp(), "x.bin"))
        raise AssertionError("assemble should fail with missing chunks")
    except ValueError:
        pass

    # file needing more than NUM_CHUNKS chunks
    fresh()
    big = os.path.join(tempfile.mkdtemp(), "big.bin")
    with open(big, "wb") as f:
        f.write(b"x" * (NUM_CHUNKS + 1))
    try:
        import_file(big, 1)
        raise AssertionError("import_file should reject too many chunks")
    except ValueError:
        pass

    # concurrency 1: a reader loops while a writer saves; reader must only
    # ever see nothing or the complete chunk
    fresh()
    n_test = min(50, NUM_CHUNKS)
    payloads = {n: bytes([n]) * 5000 for n in range(n_test)}
    errors = []
    stop = threading.Event()

    def reader():
        while not stop.is_set():
            for n, expected in payloads.items():
                data = get_chunk(n)
                if data is not None and data != expected:
                    errors.append(n)

    def writer():
        for n, data in payloads.items():
            save_chunk(n, data)
            save_chunk(n, data)   # second save is skipped while readers read

    readers = [threading.Thread(target=reader) for _ in range(3)]
    for t in readers:
        t.start()
    w = threading.Thread(target=writer)
    w.start()
    w.join()
    stop.set()
    for t in readers:
        t.join()
    assert not errors, f"reader saw partial/wrong data for chunks {errors}"
    assert list_chunks() == list(range(n_test))

    # concurrency 2: many threads save the SAME chunk, exactly one wins
    fresh()
    results = []
    threads = [threading.Thread(target=lambda: results.append(save_chunk(9, b"same")))
               for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results.count(True) == 1 and results.count(False) == 15
    assert get_chunk(9) == b"same"

    print("chunk_store OK")