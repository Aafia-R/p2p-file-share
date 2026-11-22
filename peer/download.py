"""peer/download.py  (Part 2)

Downloads the file chunk by chunk from several peers at once, checks every
hash against the manifest, saves good chunks with chunk_store, and finally
checks the whole file.

How it works
    * TWO worker threads per source peer, named "<peer id>#0" and "<peer id>#1"
      (MAX_PENDING_PER_PEER). Each worker has one blocking request at a time,
      each request uses its own TCP connection, so a peer has at most 2
      requests waiting. 4 peers -> 8 workers.
    * peer id = the real machine, worker id = one thread. The Scheduler hands
      out chunks per worker, but remembers holdings and failures per PEER.
    * The two workers of a peer share one failure count. A peer is dropped
      after PEER_MAX_FAILS failures in a row, if another source is still
      active. The LAST source is not dropped that quickly: it gets a backoff
      and SOLE_PEER_MAX_FAILS tries, so a slow or lossy link is not mistaken
      for a dead peer. Each chunk is still limited to MAX_RETRIES attempts.
    * HAVE lists are refreshed every HAVE_REFRESH_INTERVAL seconds, and (when
      started through start_download) the tracker is polled for new peers.
    * If a worker stops for any reason, the chunk it was waiting for goes back
      to the scheduler and the peer stays in use while its other worker lives.

Called by peer.py:
    ok = download.start_download(manifest, (tracker_host, tracker_port),
                                 peer_id="peer2", stop_event=stop_event)
    manifest   the manifest as a dict (parsed JSON), from fetch_manifest()
    stop_event optional threading.Event; set it to cancel. Verified chunks are
               kept, nothing is assembled, the result is False.
    returns True only if all chunks arrived AND the whole-file hash matches.
    Raises OSError / RuntimeError if the tracker cannot be reached (the caller
    may retry: repeated calls with the same manifest are safe and resume from
    the verified chunks), and ValueError for an invalid manifest (do not retry).
peer.py must call chunk_store.set_folder(...) and logger.init_logger(peer_id) first.

Limitation: manifest validation checks structure and project settings, NOT
that the hashes are genuine. A peer that sends a well-formed but made-up
manifest cannot be detected here. Comparing the file_hash of two independent
peers raises confidence, but if both send the same fake manifest it proves
nothing.

Test alone with dummy seeders (separate terminals, repo root):
    python tests/dummy_seeder.py --no-tracker
    python -m peer.download --peer-id dl1 --seeder 127.0.0.1:9101
    (--seeder can be given several times for a multi-source test)
    Use 127.0.0.1, not "localhost": on Windows "localhost" tries IPv6 first and
    every connection can then take about a second.
Chunks already in data/<peer-id>/chunks are checked and kept, so a second run
resumes. Delete data/<peer-id> for a completely fresh run.
"""

import argparse
import hashlib
import json
import os
import re
import socket
import sys
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)  # so "common" and "peer" import from any working dir

from common import messages as M
from common.settings import (BUFFER_SIZE, CHUNK_SIZE, FILE_NAME, FILE_SIZE,
                             HASH_ALGO, HAVE_REFRESH_INTERVAL,
                             MAX_PENDING_PER_PEER, NUM_CHUNKS, REQUEST_TIMEOUT)
from peer import chunk_store, logger
from peer.scheduler import Scheduler

# --- failure policy (module constants so tests can shorten them) -------------
PEER_MAX_FAILS = 3          # failures in a row before a peer is dropped, IF another source is active
SOLE_PEER_MAX_FAILS = 10    # failures in a row before the ONLY source is dropped
BACKOFF_START = 0.5         # seconds to wait after a failure when this is the only source...
BACKOFF_MAX = 4.0           # ...doubling each time up to this
STUCK_GRACE = 10.0          # a worker waits this long for HAVE refreshes/new peers when no peer holds a needed chunk
NO_PEER_GRACE = 30.0        # with no workers alive, wait this long for the tracker to list a usable peer
TRACKER_POLL_INTERVAL = 5.0 # how often the tracker is asked for new peers

_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class ChunkStoreError(Exception):
    """A saved chunk could not be removed. Retrying will not help."""


# ------------------------------------------------------------ small helpers
def _split_address(address):
    """("host", port) or "host:port"  ->  (host, port)"""
    if isinstance(address, str):
        host, port = address.rsplit(":", 1)
        return host, int(port)
    return address[0], int(address[1])


def _ask(host, port, header):
    """One request, one reply, one connection (as in the message contract).
    REQUEST_TIMEOUT applies to connecting and to every read."""
    with socket.create_connection((host, port), timeout=REQUEST_TIMEOUT) as s:
        M.send_message(s, header)
        return M.receive_message(s)


def _safe_peer_id(peer_id):
    """peer ids become folder names, so only letters, digits, _ and -."""
    if not isinstance(peer_id, str) or not _SAFE_ID_RE.fullmatch(peer_id):
        raise ValueError(f"unsafe peer id: {peer_id!r}")
    return peer_id


# ------------------------------------------------------------------ manifest
def check_manifest(m):
    """Validate a manifest against our project settings. Raises ValueError."""
    if not isinstance(m, dict):
        raise ValueError("manifest must be a JSON object")

    if (m.get("hash_algorithm") != HASH_ALGO
            or m.get("chunk_size") != CHUNK_SIZE
            or m.get("file_size") != FILE_SIZE
            or m.get("num_chunks") != NUM_CHUNKS):
        raise ValueError("manifest does not match project settings")

    file_hash = m.get("file_hash")
    if not isinstance(file_hash, str) or not _SHA256_RE.fullmatch(file_hash):
        raise ValueError("manifest file_hash is invalid")

    chunks = m.get("chunks")
    if not isinstance(chunks, list) or len(chunks) != NUM_CHUNKS:
        raise ValueError("manifest chunk list is invalid")

    for i, c in enumerate(chunks):
        if not isinstance(c, dict):
            raise ValueError(f"manifest entry {i} is invalid")
        index = c.get("index")
        if isinstance(index, bool) or not isinstance(index, int) or index != i:
            raise ValueError(f"manifest entry {i} has an invalid index")
        size = c.get("size")
        if isinstance(size, bool) or not isinstance(size, int) or size != CHUNK_SIZE:
            raise ValueError(f"manifest entry {i} has an invalid size")
        chunk_hash = c.get("hash")
        if not isinstance(chunk_hash, str) or not _SHA256_RE.fullmatch(chunk_hash):
            raise ValueError(f"manifest entry {i} has an invalid hash")


def fetch_manifest(host, port):
    """GET_MANIFEST from a peer -> validated manifest dict.
    Raises ValueError if the manifest is invalid (try the next peer)."""
    header, data = _ask(host, port, {"type": M.GET_MANIFEST})
    if header["type"] != M.MANIFEST:
        raise RuntimeError(f"peer refused GET_MANIFEST: {header.get('reason', header['type'])}")
    try:
        manifest = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ValueError(f"manifest is not valid JSON: {e}")
    check_manifest(manifest)
    return manifest


# ---------------------------------------------------------- tracker and peers
def get_peer_list(tracker_address, peer_id):
    """GET_PEERS -> list of {peer_id, host, port, chunks_held}"""
    host, port = _split_address(tracker_address)
    header, _ = _ask(host, port, {"type": M.GET_PEERS, "peer_id": peer_id})
    if header["type"] != M.PEER_LIST:
        raise RuntimeError(f"tracker refused GET_PEERS: {header.get('reason', header['type'])}")
    return header["peers"]


def get_have(peer):
    """HAVE -> set of chunk ids the peer holds (invalid ids are ignored)."""
    header, _ = _ask(peer["host"], peer["port"], {"type": M.HAVE})
    if header["type"] != M.HAVE:
        raise RuntimeError(f"peer refused HAVE: {header.get('reason', header['type'])}")
    chunks = header.get("chunks")
    if not isinstance(chunks, list):
        raise ValueError("HAVE response chunks must be a list")
    return {n for n in chunks
            if isinstance(n, int) and not isinstance(n, bool) and 0 <= n < NUM_CHUNKS}


def fetch_chunk(peer, n):
    """REQUEST_CHUNK. Returns (data, None) or (None, reason).
    reason: timeout / connection_error / not_found / bad_request / bad_reply"""
    try:
        header, data = _ask(peer["host"], peer["port"],
                            {"type": M.REQUEST_CHUNK, "chunk_id": n})
    except socket.timeout:
        return None, "timeout"
    except (OSError, ValueError):            # refused, reset, closed, broken message
        return None, "connection_error"
    if header["type"] == M.ERROR:
        return None, header.get("reason", "error")
    if header["type"] != M.CHUNK or header.get("chunk_id") != n:
        return None, "bad_reply"
    return data, None


def chunk_ok(entry, data, algorithm):
    """Does the data match the manifest entry (size and hash)?"""
    return (len(data) == entry["size"]
            and hashlib.new(algorithm, data).hexdigest() == entry["hash"])


def drop_bad_chunks(manifest):
    """Delete saved chunks that do not match the current manifest (old test
    file, corruption), so they cannot spoil the resumed download."""
    entries = {c["index"]: c for c in manifest["chunks"]}
    algorithm = manifest["hash_algorithm"]
    for n in chunk_store.list_chunks():
        data = chunk_store.get_chunk(n)
        if data is None or not chunk_ok(entries[n], data, algorithm):
            if not chunk_store.delete_chunk(n):
                raise ChunkStoreError(f"saved chunk {n} is bad and could not be deleted")
            logger.log_event("CHUNK_DISCARDED",
                             {"chunk": n, "reason": "unreadable or hash mismatch"})


# --------------------------------------------------- state shared by workers
class _PeerState:
    def __init__(self, peer):
        self.peer = peer
        self.fails = 0                          # failures in a row, shared by both workers
        self.backoff = BACKOFF_START
        self.dropped = False
        self.workers_alive = MAX_PENDING_PER_PEER
        self.last_have = 0.0


class _Swarm:
    """Everything the workers share. One lock protects the per-peer states."""

    def __init__(self, sched, manifest, stop_event):
        self.sched = sched
        self.entries = {c["index"]: c for c in manifest["chunks"]}
        self.algorithm = manifest["hash_algorithm"]
        self.stop = stop_event
        self.lock = threading.Lock()
        self.peers = {}                         # real peer id -> _PeerState
        self.threads = []

    def add_peer(self, peer):
        """Remember a source peer. False if it is already known."""
        with self.lock:
            if peer["peer_id"] in self.peers:
                return False
            self.peers[peer["peer_id"]] = _PeerState(peer)
            return True

    def start_workers(self, peer):
        """Start MAX_PENDING_PER_PEER (2) worker threads for a known peer."""
        for slot in range(MAX_PENDING_PER_PEER):
            worker_id = f"{peer['peer_id']}#{slot}"
            t = threading.Thread(target=peer_worker, name=worker_id, daemon=True,
                                 args=(peer, worker_id, self.sched, self.entries, self))
            self.threads.append(t)
            t.start()

    def is_dropped(self, pid):
        with self.lock:
            return self.peers[pid].dropped

    def have_due(self, pid):
        """True for exactly one worker per HAVE_REFRESH_INTERVAL."""
        with self.lock:
            st = self.peers[pid]
            now = time.time()
            if now - st.last_have >= HAVE_REFRESH_INTERVAL:
                st.last_have = now
                return True
            return False

    def record_success(self, pid):
        with self.lock:
            st = self.peers[pid]
            st.fails = 0
            st.backoff = BACKOFF_START

    def record_failure(self, pid):
        """Count one failure for the real peer. Returns (action, seconds):
        "drop"     this call dropped the peer (log it, then exit)
        "dropped"  the peer was already dropped (just exit)
        "backoff"  the peer is the only source: wait `seconds`, then go on
        "retry"    go on immediately"""
        with self.lock:
            st = self.peers[pid]
            if st.dropped:
                return "dropped", 0
            st.fails += 1
            another_source = any(p is not st and not p.dropped and p.workers_alive > 0
                                 for p in self.peers.values())
            if st.fails >= SOLE_PEER_MAX_FAILS or (another_source and st.fails >= PEER_MAX_FAILS):
                st.dropped = True
                self.sched.remove_peer(pid)
                return "drop", 0
            if st.fails >= PEER_MAX_FAILS:      # only source left: keep it, back off
                delay = st.backoff
                st.backoff = min(st.backoff * 2, BACKOFF_MAX)
                return "backoff", delay
            return "retry", 0

    def worker_exit(self, pid):
        """A worker of this peer ended. The peer is removed from the scheduler
        only when its LAST worker has gone."""
        with self.lock:
            st = self.peers[pid]
            st.workers_alive -= 1
            if st.workers_alive == 0:
                self.sched.remove_peer(pid)

    def active_workers(self):
        return sum(1 for t in self.threads if t.is_alive())


def _handle_failure(shared, pid, reason):
    """Apply the shared failure policy. Returns True if the worker must exit."""
    action, delay = shared.record_failure(pid)
    if action == "drop":
        logger.log_event("PEER_DROPPED", {"peer": pid, "reason": reason})
        return True
    if action == "dropped":
        return True
    if action == "backoff":
        logger.log_event("PEER_BACKOFF", {"peer": pid, "seconds": delay, "reason": reason})
        shared.stop.wait(delay)
    return False


# ------------------------------------------------------------------- workers
def peer_worker(peer, worker_id, sched, entries, shared):
    """One worker thread of one source peer: ask the scheduler for a chunk,
    request it, check the hash, save it. `entries` maps chunk id -> manifest
    entry."""
    pid = peer["peer_id"]
    stop = shared.stop
    algorithm = shared.algorithm
    stuck_since = None

    try:
        sched.register_worker(worker_id, pid)
        while not stop.is_set() and not sched.is_finished():
            if shared.is_dropped(pid):
                break

            if shared.have_due(pid):            # refresh what this peer holds
                try:
                    sched.update_peer(pid, get_have(peer))
                except (OSError, ValueError, RuntimeError) as e:
                    if _handle_failure(shared, pid, f"HAVE failed: {e}"):
                        break

            n = sched.next_chunk(worker_id, pid)
            if n is None:                       # nothing for this peer right now
                if sched.is_stuck():
                    stuck_since = stuck_since or time.time()
                    if time.time() - stuck_since > STUCK_GRACE:
                        break                   # nobody holds what is still missing
                else:
                    stuck_since = None
                stop.wait(0.1)
                continue
            stuck_since = None

            started = time.time()
            data, reason = fetch_chunk(peer, n)
            if data is not None and not chunk_ok(entries[n], data, algorithm):
                data, reason = None, "hash_mismatch"

            if data is None:                    # failed: the chunk goes back to the list
                logger.log_event("CHUNK_FAILED", {"chunk": n, "from": pid, "reason": reason})
                sched.give_back(n, pid)
                if _handle_failure(shared, pid, reason):
                    break
                continue

            shared.record_success(pid)
            chunk_store.save_chunk(n, data)     # hash already checked above
            sched.mark_done(n)
            logger.log_event("CHUNK_RECEIVED", {"chunk": n, "from": pid, "bytes": len(data),
                                                "seconds": round(time.time() - started, 3)})

    except Exception as e:                      # a bug must not silently end the whole download
        logger.log_event("PEER_DROPPED", {"peer": pid, "worker": worker_id,
                                          "reason": f"unexpected worker exception: {e}",
                                          "traceback": traceback.format_exc(limit=4)})
    finally:
        sched.release_worker(worker_id)         # give back the chunk we were waiting for
        shared.worker_exit(pid)                 # peer removed only after its last worker


# ------------------------------------------------------------- whole download
def verify_whole_file(path, manifest):
    """Hash the assembled file and compare with the manifest's file_hash."""
    h = hashlib.new(manifest["hash_algorithm"])
    size = 0
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(BUFFER_SIZE), b""):
            h.update(block)
            size += len(block)
    return size == manifest["file_size"] and h.hexdigest() == manifest["file_hash"]


def _discover(shared, refresh_peers, tracker_ok):
    """Ask the tracker for peers and start workers for new ones that hold
    chunks. Returns the new tracker_ok flag (so a failure is logged once)."""
    try:
        peers = refresh_peers()
    except (OSError, ValueError, RuntimeError) as e:
        if tracker_ok:
            logger.log_event("TRACKER_POLL_FAILED", {"reason": str(e)})
        return False
    for p in peers:
        if p.get("chunks_held", 0) > 0 and shared.add_peer(p):
            logger.log_event("PEER_ADDED", {"peer": p["peer_id"],
                                            "workers": MAX_PENDING_PER_PEER})
            shared.start_workers(p)
    return True


def run_download(manifest, peers, peer_id, output_path=None, stop_event=None,
                 refresh_peers=None):
    """Download everything. peers: list of {peer_id, host, port, chunks_held}.
    refresh_peers: optional function returning a fresh peer list; if given, new
    peers are picked up while downloading. Returns True if the finished file
    matches the manifest hash, False if it failed or was cancelled."""
    check_manifest(manifest)                    # before anything is saved
    stop_event = stop_event or threading.Event()
    if output_path is None:
        output_path = os.path.join(ROOT, "data", _safe_peer_id(peer_id), FILE_NAME)

    drop_bad_chunks(manifest)                   # only verified chunks are resumed
    sched = Scheduler(already_have=chunk_store.list_chunks())
    start_done, _ = sched.progress()

    usable = [p for p in peers if p.get("chunks_held", 0) > 0]
    if not usable and refresh_peers is None and not sched.all_done():
        logger.log_event("DOWNLOAD_FAILED", {"reason": "no peer holds any chunks"})
        print("download failed: no peer holds any chunks")
        return False

    shared = _Swarm(sched, manifest, stop_event)
    logger.log_event("DOWNLOAD_START", {"sources": [p["peer_id"] for p in usable],
                                        "workers": len(usable) * MAX_PENDING_PER_PEER,
                                        "already_have": start_done})
    print(f"downloading from {len(usable)} peer(s), {len(usable) * MAX_PENDING_PER_PEER} "
          f"workers ({start_done}/{NUM_CHUNKS} chunks already here)")

    download_started = time.time()
    for p in usable:
        if shared.add_peer(p):
            shared.start_workers(p)

    # Main thread: watch progress, pick up new peers, wait for the workers.
    last_poll = time.time()
    last_printed = start_done // 32
    idle_deadline = None
    tracker_ok = True
    while not stop_event.is_set() and not sched.is_finished():
        now = time.time()
        if refresh_peers is not None and now - last_poll >= TRACKER_POLL_INTERVAL:
            last_poll = now
            tracker_ok = _discover(shared, refresh_peers, tracker_ok)
        if shared.active_workers() == 0:        # nobody is downloading but work remains
            if refresh_peers is None:
                break
            idle_deadline = idle_deadline or now + NO_PEER_GRACE
            if now > idle_deadline:
                break
        else:
            idle_deadline = None
        done, total = sched.progress()
        if done // 32 > last_printed:
            last_printed = done // 32
            print(f"  {done}/{total} chunks")
        stop_event.wait(0.2)

    for t in list(shared.threads):              # workers stop on their own; never hang on cancel
        t.join(timeout=REQUEST_TIMEOUT * 2 if stop_event.is_set() else None)
    download_seconds = round(time.time() - download_started, 3)
    done, total = sched.progress()

    if stop_event.is_set() and not sched.all_done():
        logger.log_event("DOWNLOAD_CANCELLED", {"done": done, "download_seconds": download_seconds})
        print(f"download cancelled at {done}/{total} chunks (verified chunks are kept)")
        return False

    if not sched.all_done():
        logger.log_event("DOWNLOAD_FAILED", {"done": done, "failed": sched.failed_chunks(),
                                             "download_seconds": download_seconds})
        print(f"download FAILED: {done}/{total} chunks. Gave up on: {sched.failed_chunks()}")
        return False

    chunk_store.assemble(output_path)
    good = verify_whole_file(output_path, manifest)
    total_seconds = round(time.time() - download_started, 3)
    # "seconds" = transfer time only (what S1 compares); total adds assembly + hashing
    logger.log_event("DOWNLOAD_COMPLETE" if good else "DOWNLOAD_FAILED",
                     {"seconds": download_seconds, "download_seconds": download_seconds,
                      "total_seconds": total_seconds, "file_hash_ok": good,
                      "output": output_path})
    print(f"download complete: transfer {download_seconds} s, total {total_seconds} s, "
          f"whole-file hash {'MATCHES' if good else 'DOES NOT MATCH'}: {output_path}")
    return good


def start_download(manifest, tracker_address, peer_id="downloader", output_path=None,
                   stop_event=None):
    """Agreed entry point, called by peer.py. peer_id is needed because the
    tracker's GET_PEERS excludes the requesting peer. Also keeps polling the
    tracker for new peers while it downloads."""
    peers = get_peer_list(tracker_address, peer_id)
    return run_download(manifest, peers, peer_id, output_path, stop_event,
                        refresh_peers=lambda: get_peer_list(tracker_address, peer_id))


# ------------------------------------------------------------- run it alone
if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Download from one or more peers, without peer.py")
    ap.add_argument("--peer-id", default="dl1")
    ap.add_argument("--seeder", action="append", required=True,
                    help="host:port of a peer to download from (repeat for several)")
    args = ap.parse_args()

    peer_id = _safe_peer_id(args.peer_id)
    chunk_store.set_folder(os.path.join(ROOT, "data", peer_id, "chunks"))
    logger.init_logger(peer_id)

    peers, manifest = [], None
    for address in args.seeder:
        host, port = _split_address(address)
        peers.append({"peer_id": f"{host}:{port}".replace(":", "_").replace(".", "_"),
                      "host": host, "port": port, "chunks_held": NUM_CHUNKS})
        if manifest is None:
            try:
                manifest = fetch_manifest(host, port)
            except (OSError, ValueError, RuntimeError) as e:
                print(f"no usable manifest from {address}: {e}")
    if manifest is None:
        sys.exit("could not get a valid manifest from any peer")

    stop = threading.Event()
    try:
        ok = run_download(manifest, peers, peer_id, stop_event=stop)
    except KeyboardInterrupt:
        stop.set()
        print("cancelled")
        sys.exit(130)
    sys.exit(0 if ok else 1)