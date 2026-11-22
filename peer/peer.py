"""peer/peer.py  (Part 3)

Main controller: storage, upload server, tracker registration, heartbeat,
tracker re-registration, downloader and graceful shutdown.

Run from the repo root:
    python -m peer.peer --id peer1 --port 9101 --seed
    python -m peer.peer --id peer2 --port 9102
    python -m peer.peer --id peer2 --port 9102 --fresh   (clears ONLY data/peer2's own files)

Environment: TRACKER_HOST / TRACKER_PORT (read by common/settings.py),
             PEER_HOST (optional LAN IP sent to the tracker as advertise_host).
"""

import argparse
import hashlib
import inspect
import ipaddress
import json
import os
import re
import shutil
import signal
import socket
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)  # so "common" and "peer" import from any working dir

from common import messages as M
from common.settings import (
    BUFFER_SIZE,
    CHUNK_SIZE,
    FILE_NAME,
    FILE_SIZE,
    HASH_ALGO,
    HEARTBEAT_INTERVAL,
    NUM_CHUNKS,
    REQUEST_TIMEOUT,
    TRACKER_HOST,
    TRACKER_PORT,
)
from peer import chunk_store, download, logger, upload

DATA_DIR = os.path.join(ROOT, "data")
MANIFEST_NAME = "manifest.json"

PEER_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
HEX_HASH_RE = re.compile(r"[0-9a-f]{64}")

TRACKER_CHECK_INTERVAL = 12   # seconds between GET_PEERS "does the tracker still know me?"
REGISTER_ATTEMPTS = 5         # startup only: tracker may still be starting
REGISTER_RETRY_DELAY = 2
DISCOVERY_TIMEOUT = None      # downloader: how long to wait for a usable peer (None = until shutdown)
HEARTBEAT_CHECK_INTERVAL = 1  # heartbeat loop wakes this often; sends at once when the chunk count changed
DISCOVERY_RETRY_DELAY = 2
WAITING_LOG_INTERVAL = 10     # downloader: "waiting for peers" log period
DOWNLOAD_ATTEMPTS = 3         # start_download tries (transient errors only)
DOWNLOAD_RETRY_DELAY = 2


class StartupError(Exception):
    """Something prevented the peer from starting. Message is shown to the user."""


# ---------------------------------------------------------------- validation
def validate_peer_id(peer_id):
    """Letters, digits, '_' and '-' only (1-64 chars). Returns the id."""
    if not isinstance(peer_id, str) or not PEER_ID_RE.fullmatch(peer_id):
        raise ValueError(
            f"invalid peer id {peer_id!r}: use 1-64 letters, digits, '_' or '-'"
        )
    return peer_id


def _resolve_inside(base, *parts):
    """Resolve base/parts and make sure symlinks or '..' did not move it elsewhere."""
    base_real = os.path.realpath(base)
    expected = os.path.join(base_real, *parts)
    resolved = os.path.realpath(expected)
    # normcase: Windows paths are case-insensitive
    if os.path.normcase(resolved) != os.path.normcase(expected):
        raise ValueError(f"{expected} resolves to {resolved}, outside the data directory")
    return resolved


def peer_dir(peer_id, data_dir=DATA_DIR):
    """data/<peer_id>, resolved and guaranteed to be directly inside data_dir."""
    validate_peer_id(peer_id)
    return _resolve_inside(data_dir, peer_id)


def peer_chunk_dir(peer_id, data_dir=DATA_DIR):
    """data/<peer_id>/chunks, resolved and guaranteed to be inside data_dir."""
    validate_peer_id(peer_id)
    return _resolve_inside(data_dir, peer_id, "chunks")


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def validate_manifest(m):
    """Raise ValueError (with the reason) unless m is a usable manifest.

    LIMITATION: this checks the manifest's STRUCTURE only, not whether its hashes
    are genuine. A malicious peer could serve a well-formed manifest with hashes
    of different data. Comparing manifests from two independent peers would raise
    confidence, but would not prove authenticity if both served the same forged
    manifest. Real authenticity would need a trusted source (e.g. a signed manifest).
    """
    if not isinstance(m, dict):
        raise ValueError("manifest is not a JSON object")
    for key, want in (("num_chunks", NUM_CHUNKS), ("chunk_size", CHUNK_SIZE),
                      ("file_size", FILE_SIZE), ("hash_algorithm", HASH_ALGO)):
        got = m.get(key)
        if got != want or isinstance(got, bool):
            raise ValueError(f"manifest {key} is {got!r}, expected {want!r}")
    file_hash = m.get("file_hash")
    if not (isinstance(file_hash, str) and HEX_HASH_RE.fullmatch(file_hash)):
        raise ValueError("manifest file_hash is not a 64-character hex string")
    chunks = m.get("chunks")
    if not isinstance(chunks, list) or len(chunks) != NUM_CHUNKS:
        raise ValueError(f"manifest must list exactly {NUM_CHUNKS} chunks")
    for i, entry in enumerate(chunks):
        if not isinstance(entry, dict):
            raise ValueError(f"manifest chunk entry {i} is not an object")
        if not _is_int(entry.get("index")) or entry["index"] != i:
            raise ValueError(f"manifest chunk entry {i} has index {entry.get('index')!r}")
        if not _is_int(entry.get("size")) or entry["size"] != CHUNK_SIZE:
            raise ValueError(f"manifest chunk {i} has size {entry.get('size')!r}")
        h = entry.get("hash")
        if not (isinstance(h, str) and HEX_HASH_RE.fullmatch(h)):
            raise ValueError(f"manifest chunk {i} hash is not 64 lowercase hex characters")


# ------------------------------------------------------------------- storage
def prepare_storage(peer_id, fresh=False, data_dir=DATA_DIR):
    """Point chunk_store at this peer's own folder. With fresh=True first delete
    data/<id>/chunks, data/<id>/manifest.json and data/<id>/<FILE_NAME>, and
    nothing else."""
    pdir = peer_dir(peer_id, data_dir)
    chunk_dir = peer_chunk_dir(peer_id, data_dir)
    if fresh:
        if os.path.isdir(chunk_dir):
            shutil.rmtree(chunk_dir)
        for name in (MANIFEST_NAME, FILE_NAME):
            try:
                os.remove(os.path.join(pdir, name))
            except FileNotFoundError:
                pass
    chunk_store.set_folder(chunk_dir)
    return chunk_dir


def verify_stored_chunks(manifest):
    """SEEDER check: every chunk must be in storage and match the manifest hash."""
    for entry in manifest["chunks"]:
        n = entry["index"]
        data = chunk_store.get_chunk(n)
        if data is None:
            raise StartupError(f"chunk {n} is missing from storage after import")
        if hashlib.new(HASH_ALGO, data).hexdigest() != entry["hash"]:
            raise StartupError(f"stored chunk {n} does not match the manifest hash "
                               f"(stale chunks? restart with --fresh)")


def load_saved_manifest(peer_id, data_dir=DATA_DIR):
    """DOWNLOADER resume: returns (manifest, discarded_reason).
    manifest is the validated data/<id>/manifest.json, or None if there is none.
    A corrupt or invalid file is deleted and the reason is returned."""
    path = os.path.join(peer_dir(peer_id, data_dir), MANIFEST_NAME)
    try:
        with open(path, "r", encoding="utf-8") as f:
            manifest = json.load(f)
        validate_manifest(manifest)
        return manifest, None
    except FileNotFoundError:
        return None, None
    except (OSError, ValueError) as e:
        reason = str(e)
    try:
        os.remove(path)
    except OSError:
        pass
    return None, reason


def check_resumed_chunks(manifest):
    """DOWNLOADER resume: compare only the chunks CURRENTLY in storage with the
    manifest (unlike verify_stored_chunks, missing chunks are fine).

    A chunk with the wrong content is deleted with chunk_store.delete_chunk(n)
    when Part 2 provides it; until then this raises StartupError with a clear
    message instead of crashing. Returns (chunks_checked, removed_chunk_ids)."""
    delete = getattr(chunk_store, "delete_chunk", None)
    checked, removed = 0, []
    for n in chunk_store.list_chunks():
        data = chunk_store.get_chunk(n)
        if data is None:
            continue                          # vanished since it was listed
        checked += 1
        if hashlib.new(HASH_ALGO, data).hexdigest() == manifest["chunks"][n]["hash"]:
            continue
        if not callable(delete):
            raise StartupError(
                f"stored chunk {n} does not match the manifest, and "
                f"chunk_store.delete_chunk() is not available yet. "
                f"Restart with --fresh, or delete that chunk file by hand.")
        try:
            delete(n)
        except Exception as e:
            raise StartupError(f"chunk_store.delete_chunk({n}) failed: {e!r}") from e
        if chunk_store.has_chunk(n):
            raise StartupError(f"bad chunk {n} is still in storage after delete_chunk()")
        removed.append(n)
    return checked, removed


def import_seed_file(data_dir=DATA_DIR):
    """Seeder: check data/manifest.json and data/testfile.bin against each other,
    import the file into chunk storage, and confirm all NUM_CHUNKS chunks are
    there and correct. Fails loudly (StartupError) otherwise."""
    manifest_path = os.path.join(data_dir, MANIFEST_NAME)
    seed_path = os.path.join(data_dir, FILE_NAME)

    try:
        with open(manifest_path, "r", encoding="utf-8") as f:
            manifest = json.load(f)
        validate_manifest(manifest)
    except FileNotFoundError:
        raise StartupError(f"manifest not found: {manifest_path} "
                           f"(run tools/make_manifest.py)") from None
    except (OSError, ValueError) as e:
        raise StartupError(f"bad manifest {manifest_path}: {e}") from e

    if not os.path.isfile(seed_path):
        raise StartupError(f"seed file not found: {seed_path} (run tools/make_test_file.py)")
    size = os.path.getsize(seed_path)
    if size != FILE_SIZE:
        raise StartupError(f"seed file {seed_path} is {size} bytes, expected {FILE_SIZE}")
    digest = hashlib.new(HASH_ALGO)
    try:
        with open(seed_path, "rb") as f:
            for block in iter(lambda: f.read(BUFFER_SIZE), b""):
                digest.update(block)
    except OSError as e:
        raise StartupError(f"could not read {seed_path}: {e}") from e
    if digest.hexdigest() != manifest["file_hash"]:
        raise StartupError(f"{seed_path} does not match the manifest's file_hash "
                           f"(regenerate with tools/make_manifest.py)")

    try:
        count = chunk_store.import_file(seed_path, CHUNK_SIZE)
    except (OSError, ValueError) as e:
        raise StartupError(f"could not import {seed_path}: {e}") from e
    held = len(chunk_store.list_chunks())
    if count != NUM_CHUNKS or held != NUM_CHUNKS:
        raise StartupError(
            f"seed import gave {count} chunks ({held} in storage), expected {NUM_CHUNKS}")
    verify_stored_chunks(manifest)
    return count


def is_transient_download_error(exc):
    """Errors worth retrying: a tracker or peer that is temporarily unreachable.
    ValueError (bad data, manifest mismatch) and other RuntimeErrors are not."""
    if isinstance(exc, OSError):              # includes ConnectionError and timeouts
        return True
    return isinstance(exc, RuntimeError) and "tracker" in str(exc).lower()


# ------------------------------------------------------------ tracker client
class TrackerClient:
    """The existing tracker messages only: REGISTER, HEARTBEAT, GET_PEERS."""

    def __init__(self, address, peer_id, port, is_seed, advertise_host=None):
        self.address = (address[0], int(address[1]))
        self.peer_id = peer_id
        self.port = port
        self.is_seed = is_seed
        self.advertise_host = advertise_host

    def _request(self, header):
        with socket.create_connection(self.address, timeout=REQUEST_TIMEOUT) as s:
            M.send_message(s, header)
            return M.receive_message(s)[0]

    def register(self):
        header = {"type": M.REGISTER, "peer_id": self.peer_id,
                  "port": self.port, "is_seed": self.is_seed}
        if self.advertise_host:               # omitted entirely when not configured
            header["advertise_host"] = self.advertise_host
        reply = self._request(header)
        if reply["type"] != M.REGISTER_ACK:
            reason = reply.get("reason", reply["type"])
            msg = f"tracker refused REGISTER: {reason}"
            if reason == "bad_request":
                hint = (f"PEER_HOST is {self.advertise_host!r}" if self.advertise_host
                        else "PEER_HOST is not set")
                msg += (f" ({hint}; if it is set, check it and the advertised address. "
                        f"That is one possible cause, not a certainty)")
            raise RuntimeError(msg)

    def heartbeat(self, chunks_held):
        """One-way message, no reply."""
        with socket.create_connection(self.address, timeout=REQUEST_TIMEOUT) as s:
            M.send_message(s, {"type": M.HEARTBEAT, "peer_id": self.peer_id,
                               "chunks_held": chunks_held})

    def is_known(self):
        """GET_PEERS. True if the tracker knows us, False on ERROR unknown_peer."""
        reply = self._request({"type": M.GET_PEERS, "peer_id": self.peer_id})
        if reply["type"] == M.PEER_LIST:
            return True
        if reply["type"] == M.ERROR and reply.get("reason") == "unknown_peer":
            return False
        raise RuntimeError(f"unexpected GET_PEERS reply: {reply}")


# ---------------------------------------------------------------------- peer
class Peer:
    def __init__(self, peer_id, port, seed=False, fresh=False,
                 tracker_address=(TRACKER_HOST, TRACKER_PORT),
                 advertise_host=None, data_dir=DATA_DIR, log_dir=logger.LOG_DIR):
        self.peer_id = validate_peer_id(peer_id)
        self.port = port
        self.seed = seed
        self.fresh = fresh
        self.tracker_address = tracker_address
        self.advertise_host = advertise_host
        self.data_dir = data_dir
        self.log_dir = log_dir

        self.stop_event = threading.Event()
        self.server = None
        self.tracker = None
        self.download_ok = None               # None = not finished / not a downloader
        self._loop_threads = []
        self._download_thread = None
        self._logger_ready = False
        self._shutdown_lock = threading.Lock()
        self._shutdown_done = False

    def _log(self, event, details=None):
        # never log before init_logger, or the logger would create logs/unknown.csv
        if self._logger_ready:
            logger.log_event(event, details)

    # -------------------------------------------------------------- startup
    def start(self):
        """Startup sequence from the contract. On failure everything started so
        far is shut down and the exception is re-raised."""
        try:
            self._start()
        except BaseException:
            self.shutdown()
            raise

    def _start(self):
        # 1-2. validated in __init__; own chunk folder (cleared first with --fresh)
        prepare_storage(self.peer_id, fresh=self.fresh, data_dir=self.data_dir)

        # 3. seeder validates its file and holds all chunks BEFORE it registers
        seeded = import_seed_file(self.data_dir) if self.seed else None

        # 4. logger
        logger.init_logger(self.peer_id, self.log_dir)
        self._logger_ready = True
        self._log("PEER_STARTED", {"port": self.port, "seed": self.seed, "fresh": self.fresh})
        if seeded is not None:
            self._log("SEED_IMPORTED", {"chunks": seeded})

        # 4b. downloader resuming an earlier run: drop bad chunks BEFORE serving anything
        if not self.seed:
            self._check_resume()

        # 5. upload server BEFORE registering: own manifest first, shared one as fallback
        try:
            self.server = upload.start_upload_server(
                self.port,
                manifest_path=os.path.join(self.data_dir, MANIFEST_NAME),
                peer_manifest_path=os.path.join(
                    peer_dir(self.peer_id, self.data_dir), MANIFEST_NAME))
        except OSError as e:
            raise StartupError(f"cannot listen on port {self.port}: {e}") from e

        # 6. register (with the real port, in case port 0 was used)
        self.tracker = TrackerClient(self.tracker_address, self.peer_id,
                                     self.server.port, self.seed, self.advertise_host)
        self._register_at_startup()

        # 7. heartbeat + tracker check, then the downloader
        self._spawn(self._heartbeat_loop, "heartbeat")
        self._spawn(self._tracker_check_loop, "tracker-check")
        if not self.seed:
            self._download_thread = threading.Thread(
                target=self._download_main, name="download", daemon=True)
            self._download_thread.start()

    def _check_resume(self):
        """Validate chunks left by an earlier run against the saved manifest.
        No saved manifest, or a corrupt one (which is deleted): chunks are accepted
        provisionally and checked again once a manifest has been fetched."""
        manifest, discarded = load_saved_manifest(self.peer_id, self.data_dir)
        if discarded:
            self._log("SAVED_MANIFEST_DISCARDED", {"reason": discarded})
        if manifest is None:
            return
        checked, removed = check_resumed_chunks(manifest)
        self._log("RESUME_CHECKED", {"checked": checked, "removed": removed,
                                     "manifest": "saved"})

    def _spawn(self, target, name):
        t = threading.Thread(target=target, name=name, daemon=True)
        t.start()
        self._loop_threads.append(t)

    def _register_at_startup(self):
        """Transient failures (tracker not up yet) are retried; a refusal from the
        tracker is permanent and fails immediately."""
        last = None
        for attempt in range(1, REGISTER_ATTEMPTS + 1):
            try:
                self.tracker.register()
                self._log("REGISTERED", {"attempt": attempt})
                return
            except RuntimeError as e:
                raise StartupError(str(e)) from e
            except (OSError, ValueError) as e:
                last = e
                self._log("REGISTER_FAILED", {"attempt": attempt, "error": str(e)})
                if self.stop_event.wait(REGISTER_RETRY_DELAY):
                    break
        raise StartupError(f"could not register with tracker "
                           f"{self.tracker_address[0]}:{self.tracker_address[1]} "
                           f"after {REGISTER_ATTEMPTS} attempts: {last}")

    # ---------------------------------------------------- background loops
    def _heartbeat_loop(self):
        """Send a HEARTBEAT right away (the tracker records 0 chunks for a new
        downloader until then), again as soon as the chunk count has changed
        (checked every HEARTBEAT_CHECK_INTERVAL s), and otherwise every
        HEARTBEAT_INTERVAL s. Downloaders skip peers the tracker lists with 0
        chunks, so this is how quickly a downloader becomes a source."""
        ok = True
        last_count, last_sent = None, None
        while not self.stop_event.is_set():
            count = len(chunk_store.list_chunks())
            now = time.monotonic()
            if (count != last_count or last_sent is None
                    or now - last_sent >= HEARTBEAT_INTERVAL):
                # recorded before sending, so after a failure the next try waits
                # for a new count or HEARTBEAT_INTERVAL (no retry every second)
                last_count, last_sent = count, now
                try:
                    self.tracker.heartbeat(count)
                    if not ok:
                        self._log("HEARTBEAT_RECOVERED")
                    ok = True
                except (OSError, ValueError) as e:
                    if ok:                      # log only the first failure of a streak
                        self._log("HEARTBEAT_FAILED", {"error": str(e)})
                    ok = False
            self.stop_event.wait(min(HEARTBEAT_CHECK_INTERVAL, HEARTBEAT_INTERVAL))

    def _tracker_check_loop(self):
        while not self.stop_event.wait(TRACKER_CHECK_INTERVAL):
            self.check_tracker_once()

    def check_tracker_once(self):
        """GET_PEERS; if the tracker forgot us (ERROR unknown_peer), REGISTER again
        and immediately send a HEARTBEAT with the real chunk count."""
        try:
            if self.tracker.is_known():
                return True
            self._log("TRACKER_UNKNOWN_PEER")
            self.tracker.register()
            self._log("REREGISTERED")
        except (OSError, ValueError, RuntimeError) as e:
            self._log("TRACKER_CHECK_FAILED", {"error": str(e)})
            return False
        # REGISTER resets the tracker's chunk count (256 for seeds, 0 otherwise);
        # correct it now instead of waiting for the next periodic heartbeat.
        try:
            self.tracker.heartbeat(len(chunk_store.list_chunks()))
        except (OSError, ValueError) as e:
            self._log("HEARTBEAT_FAILED", {"error": str(e)})
        return True

    # ----------------------------------------------------------- downloader
    def _discover_manifest(self):
        """Ask the tracker for peers holding chunks and fetch a manifest from the
        first one that gives a VALID one. Returns None if shutdown was requested.
        With DISCOVERY_TIMEOUT None (the default) it waits until a seeder or
        another peer with chunks appears, logging WAITING_FOR_PEERS every
        WAITING_LOG_INTERVAL s; a number makes it give up after that long."""
        start = time.time()
        deadline = None if DISCOVERY_TIMEOUT is None else start + DISCOVERY_TIMEOUT
        next_wait_log = start
        while not self.stop_event.is_set():
            try:
                peers = download.get_peer_list(self.tracker_address, self.peer_id)
            except (OSError, ValueError, RuntimeError) as e:
                peers = []
                self._log("DISCOVERY_FAILED", {"error": str(e)})
            candidates = sorted((p for p in peers if p.get("chunks_held", 0) > 0),
                                key=lambda p: p["chunks_held"], reverse=True)
            for p in candidates:
                try:
                    manifest = download.fetch_manifest(p["host"], p["port"])
                except (OSError, ValueError, RuntimeError) as e:
                    self._log("MANIFEST_FETCH_FAILED", {"peer": p["peer_id"], "error": str(e)})
                    continue
                try:
                    validate_manifest(manifest)
                except ValueError as e:
                    self._log("MANIFEST_INVALID", {"peer": p["peer_id"], "reason": str(e)})
                    continue
                return manifest

            now = time.time()
            if deadline is not None and now >= deadline:
                raise RuntimeError(f"no peer with a valid manifest found within "
                                   f"{DISCOVERY_TIMEOUT}s")
            if now >= next_wait_log:
                self._log("WAITING_FOR_PEERS", {"waited_seconds": round(now - start),
                                                "candidates": len(candidates)})
                print(f"[{self.peer_id}] waiting for a peer with chunks...")
                next_wait_log = now + WAITING_LOG_INTERVAL
            self.stop_event.wait(DISCOVERY_RETRY_DELAY)
        return None

    def _save_manifest(self, manifest):
        """Save to data/<id>/manifest.json (tmp file + atomic rename), overwriting any
        older copy. The shared data/manifest.json is never touched."""
        pdir = peer_dir(self.peer_id, self.data_dir)
        os.makedirs(pdir, exist_ok=True)
        path = os.path.join(pdir, MANIFEST_NAME)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(manifest, f)
        for attempt in range(5):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                # Windows: the upload server may have the file open for a moment
                if attempt == 4:
                    raise
                time.sleep(0.1)

    def _download_failed(self, reason):
        self.download_ok = False
        self._log("DOWNLOAD_FAILED", {"reason": reason})
        print(f"[{self.peer_id}] download FAILED: {reason}", file=sys.stderr)

    def _start_download_with_retries(self, manifest, output):
        """Call download.start_download. Only transient errors (see
        is_transient_download_error) are retried, with stop_event.wait() as the pause
        so shutdown is never delayed. Downloaded chunks stay in chunk_store between
        attempts, and download.py rebuilds its scheduler from them on every call.
        Returns (ok, reason)."""
        kwargs = {}
        if "stop_event" in inspect.signature(download.start_download).parameters:
            kwargs["stop_event"] = self.stop_event   # once Part 2 supports cancelling
        for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
            if self.stop_event.is_set():
                return False, "stopped before the download finished"
            try:
                ok = download.start_download(manifest, self.tracker_address, self.peer_id,
                                             output_path=output, **kwargs)
                return (True, None) if ok else (False, "start_download returned False")
            except Exception as e:
                will_retry = (is_transient_download_error(e)
                              and attempt < DOWNLOAD_ATTEMPTS
                              and not self.stop_event.is_set())
                self._log("DOWNLOAD_ATTEMPT_FAILED", {"attempt": attempt,
                                                      "of": DOWNLOAD_ATTEMPTS,
                                                      "error": repr(e),
                                                      "will_retry": will_retry})
                if not will_retry:
                    if is_transient_download_error(e) and attempt == DOWNLOAD_ATTEMPTS:
                        return False, f"{attempt} attempts failed, last error: {e!r}"
                    return False, repr(e)
                if self.stop_event.wait(DOWNLOAD_RETRY_DELAY):
                    return False, "stopped while waiting to retry"
        return False, "no download attempt was made"

    def _download_main(self):
        try:
            manifest = self._discover_manifest()
            if manifest is None:
                return                          # shutting down
            self._save_manifest(manifest)
            # chunks accepted provisionally at startup are now checked against the
            # manifest we actually got (the saved one may have been missing or corrupt)
            checked, removed = check_resumed_chunks(manifest)
            self._log("RESUME_CHECKED", {"checked": checked, "removed": removed,
                                         "manifest": "fetched"})
            # file name comes from settings, never from the remote manifest
            output = os.path.join(peer_dir(self.peer_id, self.data_dir), FILE_NAME)

            ok, reason = self._start_download_with_retries(manifest, output)
            if ok and os.path.getsize(output) != FILE_SIZE:
                ok, reason = False, "assembled file has the wrong size"
            if ok:
                self.download_ok = True
                print(f"[{self.peer_id}] download verified, now seeding")
            else:
                self._download_failed(reason)
        except Exception as e:                  # never let the thread die silently
            self._download_failed(repr(e))

    # ------------------------------------------------------------- shutdown
    def request_stop(self, *_):
        """Signal-handler safe: only sets a flag."""
        self.stop_event.set()

    def shutdown(self):
        """Shared by SIGINT and SIGTERM. Safe to call more than once. Chunks on
        disk are never touched."""
        with self._shutdown_lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
        self.stop_event.set()
        me = threading.current_thread()
        for t in self._loop_threads:
            if t is not me:
                t.join(timeout=2)
        if self.server is not None:
            self.server.stop()
        # The downloader is a daemon thread. If download.py honours stop_event it
        # stops by itself; if not, chunk saves are atomic (tmp file + rename), so
        # exiting mid-download corrupts nothing.
        if self._download_thread is not None and self._download_thread is not me:
            self._download_thread.join(timeout=2)
        self._log("PEER_STOPPED")

    def run(self):
        """Start, wait for SIGINT/SIGTERM, shut down. Returns the exit code."""
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, self.request_stop)
            except (ValueError, OSError):
                pass
        try:
            self.start()
        except (StartupError, ValueError, OSError) as e:
            print(f"[{self.peer_id}] startup failed: {e}", file=sys.stderr)
            return 1
        print(f"[{self.peer_id}] running on port {self.server.port}"
              f"{' (seed)' if self.seed else ''}. Ctrl+C to stop.")
        try:
            while not self.stop_event.wait(0.5):   # timeout keeps Ctrl+C responsive on Windows
                pass
        finally:
            self.shutdown()
        return 1 if self.download_ok is False else 0


# ----------------------------------------------------------------------- CLI
def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Run one P2P file-sharing peer")
    ap.add_argument("--id", dest="peer_id", required=True, help="unique peer id")
    ap.add_argument("--port", type=int, required=True, help="TCP port to listen on")
    ap.add_argument("--seed", action="store_true", help="start as a seeder")
    ap.add_argument("--fresh", action="store_true",
                    help="clear ONLY this peer's own files under data/<id>/ first")
    args = ap.parse_args(argv)
    try:
        validate_peer_id(args.peer_id)
    except ValueError as e:
        ap.error(str(e))
    if not 1 <= args.port <= 65535:
        ap.error("--port must be between 1 and 65535")
    return args


def read_peer_host():
    """PEER_HOST env var -> validated IP string, or None when unset/empty."""
    value = (os.environ.get("PEER_HOST") or "").strip()
    if not value:
        return None
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        raise SystemExit(f"PEER_HOST={value!r} is not a valid IP address")


def main(argv=None):
    args = parse_args(argv)
    peer = Peer(args.peer_id, args.port, seed=args.seed, fresh=args.fresh,
                tracker_address=(TRACKER_HOST, TRACKER_PORT),
                advertise_host=read_peer_host())
    return peer.run()


if __name__ == "__main__":
    sys.exit(main())