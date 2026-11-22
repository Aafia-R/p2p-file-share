"""tests/dummy_downloader.py  (Part 3)

A fake downloader for testing the UPLOAD side (peer/upload.py, or any peer) on its
own. It needs no tracker, download.py or scheduler.py: it talks straight to one
peer using the messages in common/messages.py:

    GET_MANIFEST             -> manifest (every chunk's size and hash)
    HAVE                     -> which chunks the peer holds
    REQUEST_CHUNK {chunk_id} -> CHUNK + bytes, or ERROR

Every chunk is checked against the manifest hash. Nothing is written to disk
except the log CSV, so it can never disturb a real peer's chunk folder.

Run from the repo root:
    python -m tests.dummy_downloader --peer 127.0.0.1:9101
    python -m tests.dummy_downloader --peer 127.0.0.1:9101 --chunks 0-63 --concurrency 8
    python -m tests.dummy_downloader --peer 127.0.0.1:9101 --repeat 5     (timing runs)
    python -m tests.dummy_downloader --peer 127.0.0.1:9101 --ask-all      (also ask for
                                                  chunks the peer does not hold)

Exit code: 0 = every requested chunk arrived and verified, 1 = some chunks failed,
2 = could not start (peer unreachable, bad manifest, bad arguments).

Log: logs/<--id>.csv (default id: dummy_dl), appended to on every run.
CHUNK_RECEIVED / CHUNK_FAILED use the same fields as download.py. The run summary
events are DUMMY_START / DUMMY_COMPLETE, NOT DOWNLOAD_*, so experiment scripts that
look for DOWNLOAD_COMPLETE never mistake this tool for a real download.
"""

import argparse
import json
import hashlib
import math
import os
import socket
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)  # so "common" and "peer" import from any working dir

from common import messages as M
from common.settings import HASH_ALGO, MAX_RETRIES, NUM_CHUNKS, PEER_PORTS, REQUEST_TIMEOUT
from peer import logger

MIB = 1024 * 1024
NO_RETRY = {"not_found", "bad_request"}   # asking again cannot change these answers


# ------------------------------------------------------------------ arguments
def peer_address(text):
    """argparse type for --peer: "host:port" -> (host, port)."""
    try:
        host, port_text = text.rsplit(":", 1)
        port = int(port_text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not host:port, use something like 127.0.0.1:9101")
    if not host or not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a valid host:port (port must be 1-65535)")
    return host, port


def chunk_range(text):
    """argparse type for --chunks: "A-B" with 0 <= A <= B < NUM_CHUNKS."""
    try:
        lo_text, hi_text = text.split("-")
        lo, hi = int(lo_text), int(hi_text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a range, use something like 0-63")
    if not 0 <= lo <= hi < NUM_CHUNKS:
        raise argparse.ArgumentTypeError(
            f"{text!r} is out of range, need 0 <= first <= last <= {NUM_CHUNKS - 1}")
    return lo, hi


def positive_int(text):
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number")
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def positive_float(text):
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number")
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return value


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Fake downloader for testing a peer's upload side")
    p.add_argument("--peer", type=peer_address, default=("127.0.0.1", PEER_PORTS[0]),
                   help=f"host:port of the peer to download from (default 127.0.0.1:{PEER_PORTS[0]})")
    p.add_argument("--id", default="dummy_dl",
                   help="name for the log file logs/<id>.csv (default dummy_dl)")
    p.add_argument("--chunks", type=chunk_range, default=(0, NUM_CHUNKS - 1),
                   help=f"chunk range A-B to request (default 0-{NUM_CHUNKS - 1})")
    p.add_argument("--concurrency", type=positive_int, default=4,
                   help="requests in flight at once (default 4)")
    p.add_argument("--repeat", type=positive_int, default=1,
                   help="repeat the whole transfer N times, e.g. for averaging (default 1)")
    p.add_argument("--retries", type=positive_int, default=MAX_RETRIES,
                   help=f"attempts per chunk, including the first (default {MAX_RETRIES})")
    p.add_argument("--timeout", type=positive_float, default=REQUEST_TIMEOUT,
                   help=f"seconds for connecting and for each read (default {REQUEST_TIMEOUT})")
    p.add_argument("--ask-all", action="store_true",
                   help="also request chunks the peer's HAVE list does not contain "
                        "(expect ERROR not_found)")
    p.add_argument("--no-log", action="store_true", help="do not write a log CSV")
    p.add_argument("--log-dir", default=logger.LOG_DIR, help="folder for the log CSV")
    return p.parse_args(argv)


# -------------------------------------------------------------------- network
def ask(host, port, header, timeout):
    """One request, one reply, one connection (as in the message contract)."""
    with socket.create_connection((host, port), timeout=timeout) as s:
        M.send_message(s, header)
        return M.receive_message(s)


def fetch_manifest(host, port, timeout):
    header, data = ask(host, port, {"type": M.GET_MANIFEST}, timeout)
    if header["type"] != M.MANIFEST:
        raise RuntimeError(f"peer refused GET_MANIFEST: {header.get('reason', header['type'])}")
    manifest = json.loads(data.decode("utf-8"))
    if not isinstance(manifest, dict):
        raise ValueError("manifest is not a JSON object")
    if manifest.get("hash_algorithm") != HASH_ALGO:
        raise ValueError(f"manifest hash_algorithm is {manifest.get('hash_algorithm')!r}, "
                         f"expected {HASH_ALGO!r}")
    chunks = manifest.get("chunks")
    if not isinstance(chunks, list) or len(chunks) != NUM_CHUNKS:
        raise ValueError(f"manifest must list exactly {NUM_CHUNKS} chunks")
    for i, entry in enumerate(chunks):
        if (not isinstance(entry, dict) or entry.get("index") != i
                or not isinstance(entry.get("size"), int)
                or not isinstance(entry.get("hash"), str)):
            raise ValueError(f"manifest chunk entry {i} is malformed")
    return manifest


def get_have(host, port, timeout):
    header, _ = ask(host, port, {"type": M.HAVE}, timeout)
    if header["type"] != M.HAVE:
        raise RuntimeError(f"peer refused HAVE: {header.get('reason', header['type'])}")
    chunks = header.get("chunks")
    if not isinstance(chunks, list):
        raise ValueError("HAVE reply has no chunk list")
    return {n for n in chunks
            if isinstance(n, int) and not isinstance(n, bool) and 0 <= n < NUM_CHUNKS}


def fetch_one(host, port, n, entry, timeout):
    """REQUEST_CHUNK + size/hash check. Returns (data, None) or (None, reason).
    reason: timeout / connection_error / not_found / bad_request / bad_reply /
            hash_mismatch / any other reason the peer sent in ERROR."""
    try:
        header, data = ask(host, port, {"type": M.REQUEST_CHUNK, "chunk_id": n}, timeout)
    except socket.timeout:
        return None, "timeout"
    except (OSError, ValueError):             # refused, reset, closed, broken message
        return None, "connection_error"
    if header["type"] == M.ERROR:
        return None, str(header.get("reason", "error"))
    if header["type"] != M.CHUNK or header.get("chunk_id") != n:
        return None, "bad_reply"
    if len(data) != entry["size"] or hashlib.new(HASH_ALGO, data).hexdigest() != entry["hash"]:
        return None, "hash_mismatch"
    return data, None


# ------------------------------------------------------------------- transfer
def download_chunk(ctx, n):
    """Fetch one chunk with up to ctx.retries attempts. Returns a result dict."""
    entry = ctx.manifest["chunks"][n]
    attempts, reason = 0, None
    while attempts < ctx.retries:
        if ctx.stop.is_set():
            return {"chunk": n, "ok": False, "attempts": attempts, "bytes": 0,
                    "seconds": 0.0, "reason": "stopped"}
        attempts += 1
        started = time.time()
        data, reason = fetch_one(ctx.host, ctx.port, n, entry, ctx.timeout)
        elapsed = time.time() - started
        if data is not None:
            ctx.log("CHUNK_RECEIVED", {"chunk": n, "from": ctx.source,
                                       "bytes": len(data), "seconds": round(elapsed, 3)})
            return {"chunk": n, "ok": True, "attempts": attempts, "bytes": len(data),
                    "seconds": elapsed, "reason": None}
        ctx.log("CHUNK_FAILED", {"chunk": n, "from": ctx.source,
                                 "reason": reason, "attempt": attempts})
        if reason in NO_RETRY:
            break
    return {"chunk": n, "ok": False, "attempts": attempts, "bytes": 0,
            "seconds": 0.0, "reason": reason}


def run_once(ctx, ids, concurrency):
    """Request every chunk in ids, at most `concurrency` at a time."""
    results = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(download_chunk, ctx, n) for n in ids]
        try:
            for f in futures:
                results.append(f.result())
        except KeyboardInterrupt:
            ctx.stop.set()                    # running requests finish their current attempt
            pool.shutdown(wait=False, cancel_futures=True)
            raise
    return results


def summarize(results, wall):
    ok = [r for r in results if r["ok"]]
    bad = [r for r in results if not r["ok"]]
    nbytes = sum(r["bytes"] for r in ok)
    wall = max(wall, 1e-9)
    ms = sorted(r["seconds"] * 1000 for r in ok)
    return {
        "requested": len(results), "ok": len(ok), "failed": len(bad),
        "failed_chunks": sorted(r["chunk"] for r in bad),
        "reasons": Counter(r["reason"] for r in bad),
        "retries": sum(max(0, r["attempts"] - 1) for r in results),
        "bytes": nbytes, "seconds": wall, "mib_per_s": nbytes / MIB / wall,
        "lat_mean_ms": sum(ms) / len(ms) if ms else None,
        "lat_p95_ms": ms[min(len(ms) - 1, math.ceil(0.95 * len(ms)) - 1)] if ms else None,
        "lat_max_ms": ms[-1] if ms else None,
    }


def print_run(run, total, s):
    line = (f"run {run}/{total}: {s['requested']} requested, {s['ok']} ok, "
            f"{s['failed']} failed | {s['bytes'] / MIB:.1f} MiB in {s['seconds']:.2f} s "
            f"= {s['mib_per_s']:.2f} MiB/s | extra attempts: {s['retries']}")
    if s["lat_mean_ms"] is not None:
        line += (f" | chunk latency ms: mean {s['lat_mean_ms']:.0f}, "
                 f"p95 {s['lat_p95_ms']:.0f}, max {s['lat_max_ms']:.0f}")
    print(line, flush=True)
    if s["failed"]:
        reasons = ", ".join(f"{r} x{c}" for r, c in s["reasons"].most_common())
        shown = s["failed_chunks"][:10]
        more = "..." if len(s["failed_chunks"]) > 10 else ""
        print(f"  failed chunks: {shown}{more} ({reasons})", flush=True)


# ----------------------------------------------------------------------- main
def main(argv=None):
    args = parse_args(argv)
    host, port = args.peer
    source = f"{host}:{port}"

    if args.no_log:
        def log(*_args, **_kwargs):
            pass
    else:
        try:
            logger.init_logger(args.id, args.log_dir)
        except ValueError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
        log = logger.log_event

    try:
        manifest = fetch_manifest(host, port, args.timeout)
        have = get_have(host, port, args.timeout)
    except (OSError, ValueError, RuntimeError) as e:
        print(f"cannot start: {source}: {e}", file=sys.stderr)
        return 2

    lo, hi = args.chunks
    wanted = list(range(lo, hi + 1))
    ids = wanted if args.ask_all else [n for n in wanted if n in have]
    skipped = len(wanted) - len(ids)
    note = f" ({skipped} not held, skipped; use --ask-all to request them anyway)" if skipped else ""
    print(f"{source} holds {len(have)} chunks; requesting {len(ids)} of "
          f"{len(wanted)} in {lo}-{hi}{note}", flush=True)
    if not ids:
        print("nothing to request: the peer holds none of those chunks", file=sys.stderr)
        return 1

    ctx = SimpleNamespace(host=host, port=port, source=source, manifest=manifest,
                          timeout=args.timeout, retries=args.retries,
                          stop=threading.Event(), log=log)
    summaries = []
    try:
        for run in range(1, args.repeat + 1):
            log("DUMMY_START", {"source": source, "run": run, "chunks": len(ids),
                                "range": f"{lo}-{hi}", "concurrency": args.concurrency})
            started = time.time()
            results = run_once(ctx, ids, args.concurrency)
            s = summarize(results, time.time() - started)
            summaries.append(s)
            print_run(run, args.repeat, s)
            log("DUMMY_COMPLETE", {"run": run, "requested": s["requested"], "ok": s["ok"],
                                   "failed": s["failed"], "seconds": round(s["seconds"], 3),
                                   "bytes": s["bytes"], "mib_per_s": round(s["mib_per_s"], 3)})
    except KeyboardInterrupt:
        ctx.stop.set()
        print("interrupted", file=sys.stderr)
        return 130

    if len(summaries) > 1:
        speeds = [s["mib_per_s"] for s in summaries]
        times = [s["seconds"] for s in summaries]
        print(f"all {len(summaries)} runs: mean {sum(speeds) / len(speeds):.2f} MiB/s "
              f"(min {min(speeds):.2f}, max {max(speeds):.2f}), "
              f"mean time {sum(times) / len(times):.2f} s", flush=True)

    return 0 if all(s["failed"] == 0 for s in summaries) else 1


if __name__ == "__main__":
    sys.exit(main())