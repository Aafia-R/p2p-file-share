"""peer/download.py  (Part 2)

Downloads the file chunk by chunk from several peers at once, checks every
hash against the manifest, saves good chunks with chunk_store, and finally
checks the whole file.

How it works
    * TWO worker threads per source peer, named "<peer id>#0" and "<peer id>#1"
      (MAX_PENDING_PER_PEER). Each worker has one blocking request at a time,
      so a peer has at most 2 requests waiting. 4 peers -> 8 workers.
    * CONNECTION REUSE: each worker keeps ONE open TCP connection to its
      source peer and sends its REQUEST_CHUNK requests one after another over
      it (a ChunkConnection). This avoids a new TCP handshake and a new TCP
      slow start for every chunk. The two workers of a peer use two separate
      connections, so a connection never carries two requests at once.
      Connecting uses REQUEST_TIMEOUT, reading a CHUNK reply uses
      CHUNK_READ_TIMEOUT.
    * The connection is CLOSED after a timeout, a connection error, a broken
      message or an unexpected reply (a late reply could arrive later and put
      the stream out of sync); the next request opens a new one. It is KEPT
      after a correct ERROR "not_found" reply or a hash mismatch, because the
      reply itself was well-formed.
    * Before a reused connection is used, it is checked without waiting. If
      the other side closed it on purpose (the server closes idle connections
      after 10 s, old-style peers close after every reply), the worker simply
      reconnects: nothing was sent, so it is NOT a failure. If it was reset
      (on Windows a crashed peer process resets its connections), that is a
      real failure at once, so a dead peer is detected without first spending
      a reconnect attempt on it (refused connects take about 2 s on Windows).
      If the peer closes the connection on purpose just as a request is sent,
      the request is repeated ONCE on a fresh connection, not as a failure.
    * The worker closes its connection when it exits (peer dropped, download
      stopped, crash). Revived peers get new workers with new connections.
    * HAVE, GET_MANIFEST and tracker requests (GET_PEERS) still use one
      connection per request: they are small and rare.
    * peer id = the real machine, worker id = one thread. The Scheduler hands
      out chunks per worker, but remembers holdings and failures per PEER.
    * The two workers of a peer share one failure count. A peer is dropped
      after PEER_MAX_FAILS failures in a row, if another source is still
      active. The LAST source is not dropped that quickly: it gets a backoff
      and SOLE_PEER_MAX_FAILS tries, so a slow or lossy link is not mistaken
      for a dead peer. A "not_found" reply (out-of-date HAVE) is not a failure.
    * HAVE lists are refreshed every HAVE_REFRESH_INTERVAL seconds, and (when
      started through start_download) the tracker is polled for new peers.
    * A peer whose workers have all stopped (dropped, crashed) is REVIVED with
      new workers when the tracker lists it again, at most once per
      REVIVE_COOLDOWN seconds, using the address the tracker reports now.
    * A chunk gets MAX_RETRIES attempts per round. After that it gets a new
      round as soon as a peer that has not failed it reports it in HAVE (for
      example a peer that joined later), or else after GIVE_UP_COOLDOWN s.
      The download fails only when no new chunk has arrived for
      NO_PROGRESS_TIMEOUT seconds, or, without tracker polling, when no
      worker is left.
    * Chunk order is "random" (a fixed shuffled order per downloader, seeded
      with its peer id), so downloaders hold different chunks and can serve
      each other instead of all fetching the same chunks from the seeder.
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

fetch_chunk(peer, n) still works on its own (one connection, closed after the
request). fetch_chunk(peer, n, conn) reuses a ChunkConnection.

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
TRACKER_POLL_INTERVAL = 2.0 # how often the tracker is asked for new (or returning) peers
CHUNK_READ_TIMEOUT = 10.0   # per socket read while receiving a CHUNK reply (connecting still uses REQUEST_TIMEOUT)
REVIVE_COOLDOWN = 5.0       # a peer whose workers all stopped is revived at most this often
GIVE_UP_COOLDOWN = 10.0     # a chunk that used all MAX_RETRIES attempts waits this long for a new round
NO_PROGRESS_TIMEOUT = 120.0 # give up when no new chunk has arrived for this long
CHUNK_STRATEGY = "random"   # scheduler order: "random" (default), "in_order" or "rarest"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")  # lowercase only, like hexdigest() and peer.py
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


def _ask(host, port, header, read_timeout=None):
    """One request, one reply, one connection. Used for HAVE, GET_MANIFEST and
    tracker requests (small and rare). REQUEST_TIMEOUT applies to connecting.
    Every later send/read uses read_timeout if given, else REQUEST_TIMEOUT too.
    (Chunk requests no longer use this: see ChunkConnection / fetch_chunk.)"""
    with socket.create_connection((host, port), timeout=REQUEST_TIMEOUT) as s:
        if read_timeout is not None:
            s.settimeout(read_timeout)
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
def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_peer_entry(p):
    """One PEER_LIST record with every field the downloader uses, all valid."""
    return (isinstance(p, dict)
            and isinstance(p.get("peer_id"), str) and p["peer_id"] != ""
            and isinstance(p.get("host"), str) and p["host"] != ""
            and _is_int(p.get("port")) and 1 <= p["port"] <= 65535
            and _is_int(p.get("chunks_held")) and 0 <= p["chunks_held"] <= NUM_CHUNKS)


def get_peer_list(tracker_address, peer_id):
    """GET_PEERS -> list of {peer_id, host, port, chunks_held}.
    Raises ValueError if the reply has no peers list (callers treat that like
    an unreachable tracker). Malformed records are skipped, so one bad entry
    cannot crash the download loop with a KeyError or TypeError."""
    host, port = _split_address(tracker_address)
    header, _ = _ask(host, port, {"type": M.GET_PEERS, "peer_id": peer_id})
    if header["type"] != M.PEER_LIST:
        raise RuntimeError(f"tracker refused GET_PEERS: {header.get('reason', header['type'])}")
    peers = header.get("peers")
    if not isinstance(peers, list):
        raise ValueError("tracker PEER_LIST reply has no valid 'peers' list")
    return [p for p in peers if _valid_peer_entry(p)]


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


class ChunkConnection:
    """One reusable TCP connection to one peer, used only for REQUEST_CHUNK.
    sock is None while the connection is closed. It is opened when the first
    request needs it and closed after a failure or by the owner (the worker).
    Only ONE thread may use a ChunkConnection (each worker has its own)."""

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.sock = None

    def open(self):
        """Connect (REQUEST_TIMEOUT applies to connecting)."""
        self.sock = socket.create_connection((self.host, self.port),
                                             timeout=REQUEST_TIMEOUT)

    def close(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def state(self):
        """Look at an open connection WITHOUT waiting, before reusing it:
        "alive"   nothing has arrived: the peer still holds it open
        "closed"  the peer closed it on purpose (FIN: idle timeout, or an
                  old-style peer that closes after every reply), or a stray
                  byte is waiting (the stream is out of sync). Reconnect.
        "reset"   the connection was reset (RST). On Windows a peer process
                  that crashes resets its connections, so the peer is gone."""
        try:
            self.sock.setblocking(False)
            try:
                self.sock.recv(1, socket.MSG_PEEK)
            finally:
                self.sock.setblocking(True)
        except BlockingIOError:
            return "alive"
        except OSError:
            return "reset"
        return "closed"


class _PoliteClose(ConnectionError):
    """The peer closed the connection (FIN) before any reply byte arrived."""


def fetch_chunk(peer, n, conn=None):
    """REQUEST_CHUNK. Returns (data, None) or (None, reason).
    reason: timeout / connection_error / not_found / bad_request / bad_reply

    conn: optional ChunkConnection that is kept open between calls. Without
    it, a temporary connection is used and closed (one request, as before).

    Rules for a connection that is reused:
      * BEFORE sending, the connection is checked without waiting
        (ChunkConnection.state). Closed on purpose by the peer (idle timeout,
        old-style peer) -> reconnect; nothing was sent, so this is NOT a
        failure. Reset (the peer process crashed) -> a real failure at once,
        without first spending a reconnect attempt on a dead peer.
      * timeout, connection error, malformed message, bad_reply -> the
        connection is closed (a late reply could break the stream order).
      * ERROR reply (e.g. not_found) -> the connection is kept.
      * if the peer closes a reused connection on purpose just as the request
        is sent (a race with the idle timeout), so it ends with a polite close
        before any reply byte, the request is repeated ONCE on a fresh
        connection. That is not a failure. A reset, or a failure on a fresh
        connection, is a real failure and is never retried here."""
    own = conn is None
    if own:
        conn = ChunkConnection(peer["host"], peer["port"])
    request = {"type": M.REQUEST_CHUNK, "chunk_id": n}
    try:
        for attempt in (1, 2):
            if conn.sock is not None:
                state = conn.state()
                if state == "reset":            # peer crashed: report it now
                    conn.close()
                    return None, "connection_error"
                if state == "closed":           # closed on purpose while idle: just reconnect
                    conn.close()
            was_open = conn.sock is not None    # True = reused connection
            try:
                if not was_open:
                    conn.open()
                conn.sock.settimeout(CHUNK_READ_TIMEOUT)
                M.send_message(conn.sock, request)
                # Peek at the first reply byte WITHOUT removing it. b"" means the
                # peer closed the connection politely before answering.
                if conn.sock.recv(1, socket.MSG_PEEK) == b"":
                    raise _PoliteClose("peer closed the connection before replying")
                header, data = M.receive_message(conn.sock)
            except socket.timeout:
                conn.close()
                return None, "timeout"
            except _PoliteClose:
                conn.close()
                if was_open and attempt == 1:
                    continue                    # race with an idle close: retry once, fresh
                return None, "connection_error"
            except (OSError, ValueError):       # refused, reset, broken message
                conn.close()
                return None, "connection_error"

            if header["type"] == M.ERROR:       # well-formed: connection stays usable
                return None, header.get("reason", "error")
            if header["type"] != M.CHUNK or header.get("chunk_id") != n:
                conn.close()                    # unexpected reply: stream may be out of sync
                return None, "bad_reply"
            return data, None
        return None, "connection_error"         # not reached: attempt 2 always returns above
    finally:
        if own:
            conn.close()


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
        self.stopped_at = 0.0                   # when the last worker stopped (for REVIVE_COOLDOWN)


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

    def revive_peer(self, peer):
        """A KNOWN peer is listed by the tracker again. If all its workers have
        stopped (dropped, crashed) at least REVIVE_COOLDOWN seconds ago, reset
        its failure state, take the address the tracker reports now, and
        return the peer dict to start new workers with. Otherwise None.
        Requiring zero live workers means a peer never has duplicate workers."""
        with self.lock:
            st = self.peers.get(peer["peer_id"])
            if st is None or st.workers_alive > 0:
                return None
            if time.time() - st.stopped_at < REVIVE_COOLDOWN:
                return None
            st.peer = dict(st.peer, host=peer["host"], port=peer["port"])
            st.fails = 0
            st.backoff = BACKOFF_START
            st.dropped = False
            st.workers_alive = MAX_PENDING_PER_PEER
            st.last_have = 0.0                  # the new workers ask HAVE first
            return st.peer

    def start_workers(self, peer):
        """Start MAX_PENDING_PER_PEER (2) worker threads for a known peer.
        Each worker opens its own connection (new workers = new connections)."""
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
                st.stopped_at = time.time()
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
    entry. The worker owns ONE ChunkConnection to its peer and reuses it for
    all its chunk requests; it is closed when the worker exits."""
    pid = peer["peer_id"]
    stop = shared.stop
    algorithm = shared.algorithm
    conn = ChunkConnection(peer["host"], peer["port"])   # opened by the first request

    try:
        sched.register_worker(worker_id, pid)
        # Runs until EVERY chunk is done. Chunks that used up their attempts
        # get another round later (retry_gave_up), so "nothing to do right
        # now" is not a reason to quit. run_download stops us via shared.stop.
        while not stop.is_set() and not sched.all_done():
            if shared.is_dropped(pid):
                break

            if shared.have_due(pid):            # refresh what this peer holds
                try:
                    retried = sched.update_peer(pid, get_have(peer))
                    if retried:                 # it holds chunks that were given up
                        logger.log_event("CHUNKS_RETRIED", {"chunks": retried, "from": pid,
                                                            "reason": "new source"})
                except (OSError, ValueError, RuntimeError) as e:
                    if _handle_failure(shared, pid, f"HAVE failed: {e}"):
                        break

            n = sched.next_chunk(worker_id, pid)
            if n is None:                       # nothing for this peer right now
                stop.wait(0.1)
                continue

            started = time.time()
            data, reason = fetch_chunk(peer, n, conn)
            if data is not None and not chunk_ok(entries[n], data, algorithm):
                data, reason = None, "hash_mismatch"   # reply was well-formed: connection stays open

            if data is None:                    # failed: the chunk goes back to the list
                logger.log_event("CHUNK_FAILED", {"chunk": n, "from": pid, "reason": reason})
                sched.give_back(n, pid, reason)
                if reason == "not_found":
                    # the peer answered correctly, it just lacks the chunk
                    # (stale HAVE): neither the chunk nor the peer failed
                    continue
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
        conn.close()                            # whatever the reason we stop, free the socket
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
    """Ask the tracker for peers. Start workers for NEW peers that hold
    chunks, and REVIVE known peers whose workers have all stopped (see
    _Swarm.revive_peer). Given-up chunks a new peer holds get a new round as
    soon as its first HAVE arrives (Scheduler.update_peer). Returns the new
    tracker_ok flag (so a failure is logged once)."""
    try:
        peers = refresh_peers()
    except (OSError, ValueError, RuntimeError) as e:
        if tracker_ok:
            logger.log_event("TRACKER_POLL_FAILED", {"reason": str(e)})
        return False
    for p in peers:
        if p.get("chunks_held", 0) <= 0:
            continue
        if shared.add_peer(p):
            logger.log_event("PEER_ADDED", {"peer": p["peer_id"],
                                            "workers": MAX_PENDING_PER_PEER})
            shared.start_workers(p)
        else:
            revived = shared.revive_peer(p)
            if revived is None:
                continue
            logger.log_event("PEER_REVIVED", {"peer": p["peer_id"], "host": revived["host"],
                                              "port": revived["port"],
                                              "workers": MAX_PENDING_PER_PEER})
            shared.start_workers(revived)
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
    sched = Scheduler(already_have=chunk_store.list_chunks(),
                      strategy=CHUNK_STRATEGY, seed=peer_id)
    start_done, _ = sched.progress()

    usable = [p for p in peers if p.get("chunks_held", 0) > 0]
    if not usable and refresh_peers is None and not sched.all_done():
        logger.log_event("DOWNLOAD_FAILED", {"reason": "no peer holds any chunks"})
        print("download failed: no peer holds any chunks")
        return False

    # The workers get their OWN stop event: run_download sets it when it is
    # finished for any reason. The caller's stop_event only means "cancel".
    workers_stop = threading.Event()
    shared = _Swarm(sched, manifest, workers_stop)
    logger.log_event("DOWNLOAD_START", {"sources": [p["peer_id"] for p in usable],
                                        "workers": len(usable) * MAX_PENDING_PER_PEER,
                                        "already_have": start_done})
    print(f"downloading from {len(usable)} peer(s), {len(usable) * MAX_PENDING_PER_PEER} "
          f"workers ({start_done}/{NUM_CHUNKS} chunks already here)")

    download_started = time.time()
    for p in usable:
        if shared.add_peer(p):
            shared.start_workers(p)

    # Main thread: watch progress, pick up new and returning peers, give
    # given-up chunks a new round, and decide when to stop.
    last_poll = time.time()
    last_printed = start_done // 32
    last_done, last_progress = start_done, time.time()
    tracker_ok = True
    fail_reason = None
    while not stop_event.is_set() and not sched.all_done():
        now = time.time()
        if refresh_peers is not None and now - last_poll >= TRACKER_POLL_INTERVAL:
            last_poll = now
            tracker_ok = _discover(shared, refresh_peers, tracker_ok)
        retried = sched.retry_gave_up(GIVE_UP_COOLDOWN)
        if retried:
            logger.log_event("CHUNKS_RETRIED", {"chunks": retried, "reason": "cooldown"})
        done, total = sched.progress()
        if done > last_done:
            last_done, last_progress = done, now
        if refresh_peers is None and shared.active_workers() == 0:
            fail_reason = "no source left"      # nobody can be added without a tracker
            break
        if now - last_progress >= NO_PROGRESS_TIMEOUT:
            fail_reason = f"no new chunk for {NO_PROGRESS_TIMEOUT:g} s"
            break
        if done // 32 > last_printed:
            last_printed = done // 32
            print(f"  {done}/{total} chunks")
        stop_event.wait(0.2)

    workers_stop.set()                          # finished, failed or cancelled: stop all workers
    for t in list(shared.threads):              # never hang: a worker is at most in one request
        t.join(timeout=REQUEST_TIMEOUT * 2)
    download_seconds = round(time.time() - download_started, 3)
    done, total = sched.progress()

    if stop_event.is_set() and not sched.all_done():
        logger.log_event("DOWNLOAD_CANCELLED", {"done": done, "download_seconds": download_seconds})
        print(f"download cancelled at {done}/{total} chunks (verified chunks are kept)")
        return False

    if not sched.all_done():
        logger.log_event("DOWNLOAD_FAILED", {"done": done, "reason": fail_reason,
                                             "failed": sched.failed_chunks(),
                                             "download_seconds": download_seconds})
        print(f"download FAILED: {done}/{total} chunks ({fail_reason}). "
              f"Chunks given up in the last round: {sched.failed_chunks()}")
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