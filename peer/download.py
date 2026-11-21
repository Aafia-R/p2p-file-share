"""peer/download.py  (Part 2)

Downloads the file chunk by chunk, checks every hash against the manifest,
saves good chunks with chunk_store, and finally checks the whole file.

STEP 1 (this version): downloads from ONE source peer, one request at a time.
STEP 2 (next): several peers at once, max 2 waiting requests per peer, HAVE
refresh every 2 s, and recovery when a peer dies. The pieces below (Scheduler,
peer_worker) are already written so that step 2 only adds more workers.

Called by peer.py:
    ok = download.start_download(manifest, (tracker_host, tracker_port),
                                 peer_id="peer2")
    manifest = the manifest as a dict (parsed JSON). Use download.fetch_manifest(host, port)
               to get it from a seeder (GET_MANIFEST).
    returns True only if all chunks arrived AND the whole-file hash matches.
peer.py must call chunk_store.set_folder(...) and logger.init_logger(peer_id) first.

Test alone with the dummy seeder (two terminals, repo root):
    python tests/dummy_seeder.py --no-tracker
    python -m peer.download --peer-id dl1 --seeder localhost:9101
Chunks already in data/<peer-id>/chunks are kept, so a second run resumes.
Delete data/<peer-id> for a completely fresh run.
"""

import argparse
import hashlib
import json
import os
import socket
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)  # so "common" and "peer" import from any working dir

from common import messages as M
from common.settings import BUFFER_SIZE, NUM_CHUNKS, REQUEST_TIMEOUT
from peer import chunk_store, logger
from peer.scheduler import Scheduler

# A source peer is dropped after this many failed requests IN A ROW
# (each chunk is separately limited to MAX_RETRIES attempts by the scheduler).
PEER_MAX_FAILS = 3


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


# ------------------------------------------------------- tracker and manifest
def get_peer_list(tracker_address, peer_id):
    """GET_PEERS -> list of {peer_id, host, port, chunks_held}"""
    host, port = _split_address(tracker_address)
    header, _ = _ask(host, port, {"type": M.GET_PEERS, "peer_id": peer_id})
    if header["type"] != M.PEER_LIST:
        raise RuntimeError(f"tracker refused GET_PEERS: {header.get('reason', header['type'])}")
    return header["peers"]


def fetch_manifest(host, port):
    """GET_MANIFEST from a peer -> manifest dict."""
    header, data = _ask(host, port, {"type": M.GET_MANIFEST})
    if header["type"] != M.MANIFEST:
        raise RuntimeError(f"peer refused GET_MANIFEST: {header.get('reason', header['type'])}")
    manifest = json.loads(data.decode("utf-8"))
    if manifest.get("num_chunks") != NUM_CHUNKS:
        raise ValueError(f"manifest has {manifest.get('num_chunks')} chunks, "
                         f"settings say {NUM_CHUNKS}")
    return manifest


# ------------------------------------------------------------ one source peer
def get_have(peer):
    """HAVE -> set of chunk ids the peer holds (invalid ids are ignored)."""
    header, _ = _ask(peer["host"], peer["port"], {"type": M.HAVE})
    if header["type"] != M.HAVE:
        raise RuntimeError(f"peer refused HAVE: {header.get('reason', header['type'])}")
    return {n for n in header.get("chunks", [])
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


def peer_worker(peer, sched, manifest):
    """Download loop for ONE source peer. Step 2 starts one of these per peer."""
    pid = peer["peer_id"]
    entries = {c["index"]: c for c in manifest["chunks"]}
    algorithm = manifest["hash_algorithm"]

    try:
        sched.update_peer(pid, get_have(peer))
    except (OSError, ValueError, RuntimeError) as e:
        logger.log_event("PEER_DROPPED", {"peer": pid, "reason": f"HAVE failed: {e}"})
        return

    fails_in_a_row = 0
    while not sched.is_finished():
        n = sched.next_chunk(pid)
        if n is None:                         # nothing for this peer right now
            if sched.is_stuck():
                break
            time.sleep(0.1)
            continue

        started = time.time()
        data, reason = fetch_chunk(peer, n)
        if data is not None and not chunk_ok(entries[n], data, algorithm):
            data, reason = None, "hash_mismatch"

        if data is None:                      # failed: chunk goes back to the list
            logger.log_event("CHUNK_FAILED", {"chunk": n, "from": pid, "reason": reason})
            sched.give_back(n, pid)
            fails_in_a_row += 1
            if fails_in_a_row >= PEER_MAX_FAILS:
                logger.log_event("PEER_DROPPED", {"peer": pid, "reason": reason})
                sched.remove_peer(pid)
                return
            continue

        fails_in_a_row = 0
        chunk_store.save_chunk(n, data)       # hash already checked above
        sched.mark_done(n)
        logger.log_event("CHUNK_RECEIVED", {"chunk": n, "from": pid, "bytes": len(data),
                                            "seconds": round(time.time() - started, 3)})
        done, total = sched.progress()
        if done % 32 == 0 or done == total:
            print(f"  {done}/{total} chunks")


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


def run_download(manifest, peers, peer_id, output_path=None):
    """Download everything from the given peers (STEP 1: only the first usable
    one). Returns True if the finished file matches the manifest hash."""
    if manifest.get("num_chunks") != NUM_CHUNKS:
        raise ValueError("manifest num_chunks does not match settings.NUM_CHUNKS")
    output_path = output_path or os.path.join("data", peer_id, manifest["file_name"])

    usable = sorted((p for p in peers if p.get("chunks_held", 0) > 0),
                    key=lambda p: p["chunks_held"], reverse=True)
    if not usable:
        logger.log_event("DOWNLOAD_FAILED", {"reason": "no peer holds any chunks"})
        print("download failed: no peer holds any chunks")
        return False

    sched = Scheduler(already_have=chunk_store.list_chunks())
    start_done, _ = sched.progress()
    logger.log_event("DOWNLOAD_START", {"source": usable[0]["peer_id"],
                                        "already_have": start_done})
    print(f"downloading from {usable[0]['peer_id']} "
          f"({start_done}/{NUM_CHUNKS} chunks already here)")
    started = time.time()

    peer_worker(usable[0], sched, manifest)   # step 2: one thread per peer

    if not sched.all_done():
        done, total = sched.progress()
        logger.log_event("DOWNLOAD_FAILED", {"done": done, "failed": sched.failed_chunks()})
        print(f"download FAILED: {done}/{total} chunks. Gave up on: {sched.failed_chunks()}")
        return False

    chunk_store.assemble(output_path)
    good = verify_whole_file(output_path, manifest)
    seconds = round(time.time() - started, 2)
    logger.log_event("DOWNLOAD_COMPLETE" if good else "DOWNLOAD_FAILED",
                     {"seconds": seconds, "file_hash_ok": good, "output": output_path})
    print(f"download complete in {seconds} s, whole-file hash "
          f"{'MATCHES' if good else 'DOES NOT MATCH'}: {output_path}")
    return good


def start_download(manifest, tracker_address, peer_id="downloader", output_path=None):
    """Agreed entry point, called by peer.py. peer_id is needed because the
    tracker's GET_PEERS excludes the requesting peer."""
    peers = get_peer_list(tracker_address, peer_id)
    return run_download(manifest, peers, peer_id, output_path)


# ------------------------------------------------------------- run it alone
if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Download from one peer, without peer.py")
    ap.add_argument("--peer-id", default="dl1")
    ap.add_argument("--seeder", required=True, help="host:port of the peer to download from")
    args = ap.parse_args()

    host, port = _split_address(args.seeder)
    chunk_store.set_folder(os.path.join(ROOT, "data", args.peer_id, "chunks"))
    logger.init_logger(args.peer_id)
    manifest = fetch_manifest(host, port)
    peers = [{"peer_id": f"{host}:{port}", "host": host, "port": port,
              "chunks_held": NUM_CHUNKS}]
    out = os.path.join(ROOT, "data", args.peer_id, manifest["file_name"])
    sys.exit(0 if run_download(manifest, peers, args.peer_id, out) else 1)