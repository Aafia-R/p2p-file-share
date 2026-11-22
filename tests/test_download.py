"""tests/test_download.py  (Part 2)

End-to-end tests for peer/download.py using dummy seeders and fault-injecting
fake peers. Run from the repo root (needs data/testfile.bin and
data/manifest.json from tools/make_test_file.py and tools/make_manifest.py):

    python tests/test_download.py

Dummy seeders use ports 19401-19420 and leave nothing behind (their
data/dummy* folders and the temporary download folders are removed at the end).
"""

import csv
import glob
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from common import messages as M
from common.settings import CHUNK_SIZE, NUM_CHUNKS
from peer import chunk_store, download, logger
from peer.scheduler import Scheduler

DATA = os.path.join(ROOT, "data")
if not (os.path.exists(os.path.join(DATA, "testfile.bin"))
        and os.path.exists(os.path.join(DATA, "manifest.json"))):
    sys.exit("need data/testfile.bin and data/manifest.json first "
             "(python -m tools.make_test_file; python -m tools.make_manifest)")

manifest = json.load(open(os.path.join(DATA, "manifest.json")))
ORIGINAL_HASH = manifest["file_hash"]
processes = []
temp_dirs = []


# ------------------------------------------------------------------ helpers
def start_seeder(port, *extra):
    p = subprocess.Popen([sys.executable, os.path.join(ROOT, "tests", "dummy_seeder.py"),
                          "--port", str(port), "--no-tracker", *extra],
                         cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    processes.append(p)
    for _ in range(150):
        time.sleep(0.2)
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return p
        except OSError:
            pass
    raise SystemExit(f"seeder on port {port} did not start")


def peer(port, held=NUM_CHUNKS):
    return {"peer_id": f"s{port}", "host": "127.0.0.1", "port": port, "chunks_held": held}


def new_peer(name):
    """Fresh chunk folder + log file for one test. Returns the folder."""
    base = tempfile.mkdtemp()
    temp_dirs.append(base)
    chunk_store.set_folder(os.path.join(base, "chunks"))
    logger.init_logger(name, log_dir=base)
    return base


def events(base, name, kind=None):
    with open(os.path.join(base, f"{name}.csv")) as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r["d"] = json.loads(r["details"])
    return [r for r in rows if kind is None or r["event_type"] == kind]


def file_hash(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def run(name, peers, **kw):
    """Run a download into a temp folder. Returns (ok, base, out_path)."""
    base = new_peer(name)
    out = os.path.join(base, "out.bin")
    ok = download.run_download(manifest, peers, name, out, **kw)
    return ok, base, out


def sample_workers(prefixes, stop):
    seen = set()
    while not stop.is_set():
        for t in threading.enumerate():
            if any(t.name.startswith(p) for p in prefixes) and "#" in t.name:
                seen.add(t.name)
        time.sleep(0.005)
    return seen


def run_sampled(name, peers, **kw):
    seen, stop = set(), threading.Event()
    def sampler():
        seen.update(sample_workers([p["peer_id"] for p in peers], stop))
    t = threading.Thread(target=sampler); t.start()
    try:
        result = run(name, peers, **kw)
    finally:
        stop.set(); t.join()
    return result, seen


class SimplePeer(threading.Thread):
    """A tiny fake peer serving data/testfile.bin with scripted misbehaviour."""
    def __init__(self, port, fail_first=0, hold=None, have_reply=None, corrupt=None):
        super().__init__(daemon=True)
        self.s = socket.socket()
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(("127.0.0.1", port)); self.s.listen(50)
        self.fail_first, self.hold = fail_first, hold if hold is not None else range(NUM_CHUNKS)
        self.have_reply, self.corrupt = have_reply, corrupt
        self.requests = 0
        self.lock = threading.Lock()
        self.f = open(os.path.join(DATA, "testfile.bin"), "rb")
    def run(self):
        while True:
            c, _ = self.s.accept()
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()
    def serve(self, c):
        try:
            h, _ = M.receive_message(c)
            if h["type"] == "HAVE":
                M.send_message(c, {"type": "HAVE",
                                   "chunks": self.have_reply if self.have_reply is not None
                                   else list(self.hold)})
            elif h["type"] == "REQUEST_CHUNK":
                with self.lock:
                    self.requests += 1
                    fail = self.requests <= self.fail_first
                    n = h["chunk_id"]
                    self.f.seek(n * CHUNK_SIZE); data = self.f.read(CHUNK_SIZE)
                if fail:
                    return                      # close without answering
                if self.corrupt and n in self.corrupt:
                    data = b"\x00" + data[1:]
                M.send_message(c, {"type": "CHUNK", "chunk_id": n}, data)
        except Exception:
            pass
        finally:
            c.close()


def expect_value_error(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"{fn.__name__} should have raised ValueError")


# keep the failure tests fast
download.BACKOFF_START = 0.05
download.BACKOFF_MAX = 0.2
download.STUCK_GRACE = 1.0
download.TRACKER_POLL_INTERVAL = 0.3
download.NO_PEER_GRACE = 3.0

try:
    # ---- 1. one source: exactly two workers, correct file ------------------
    start_seeder(19401, "--delay", "0.01")
    (ok, base, out), seen = run_sampled("t1", [peer(19401)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert seen == {"s19401#0", "s19401#1"}, seen
    start = events(base, "t1", "DOWNLOAD_START")[0]["d"]
    assert start["workers"] == 2 and start["sources"] == ["s19401"], start
    done = events(base, "t1", "DOWNLOAD_COMPLETE")[0]["d"]
    assert done["download_seconds"] <= done["total_seconds"] and done["seconds"] == done["download_seconds"]
    print("TEST 1 OK: 1 source -> exactly 2 workers, file correct, transfer time and total time logged")

    # ---- 2. four sources: eight workers, chunks from several peers ---------
    for port in (19402, 19403, 19404):
        start_seeder(port, "--delay", "0.01")
    four = [peer(p) for p in (19401, 19402, 19403, 19404)]
    (ok, base, out), seen = run_sampled("t2", four)
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert len(seen) == 8 and {w.split("#")[0] for w in seen} == {p["peer_id"] for p in four}, seen
    sources = {e["d"]["from"] for e in events(base, "t2", "CHUNK_RECEIVED")}
    assert len(sources) == 4, sources
    assert events(base, "t2", "DOWNLOAD_START")[0]["d"]["workers"] == 8
    print("TEST 2 OK: 4 sources -> exactly 8 workers, chunks came from all 4 peers")

    # ---- 3. two partial seeders together hold the whole file ---------------
    start_seeder(19405, "--only", "0-127")
    start_seeder(19406, "--only", "128-255")
    ok, base, out = run("t3", [peer(19405, 128), peer(19406, 128)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    by_peer = {}
    for e in events(base, "t3", "CHUNK_RECEIVED"):
        by_peer.setdefault(e["d"]["from"], set()).add(e["d"]["chunk"])
    assert by_peer["s19405"] == set(range(128)) and by_peer["s19406"] == set(range(128, 256))
    print("TEST 3 OK: two partial seeders -> each served only its own half")

    # ---- 4. a worker crashes: the other worker of that peer continues ------
    real_chunk_ok, fired = download.chunk_ok, []
    def crash_once(entry, data, algorithm):
        if threading.current_thread().name.endswith("#0") and not fired:
            fired.append(1)
            raise RuntimeError("boom")
        return real_chunk_ok(entry, data, algorithm)
    download.chunk_ok = crash_once
    try:
        ok, base, out = run("t4", [peer(19401)])
    finally:
        download.chunk_ok = real_chunk_ok
    assert ok and file_hash(out) == ORIGINAL_HASH, "one crashed worker must not stop the download"
    crash = [e for e in events(base, "t4", "PEER_DROPPED") if "boom" in e["d"]["reason"]]
    assert len(crash) == 1 and crash[0]["d"]["worker"].endswith("#0") and "traceback" in crash[0]["d"]
    print("TEST 4 OK: crashed worker logged with traceback, its chunk was released, download finished")

    # ---- 5. a peer is removed only after its LAST worker exits -------------
    sched = Scheduler()
    shared = download._Swarm(sched, manifest, threading.Event())
    shared.add_peer({"peer_id": "P", "host": "x", "port": 1, "chunks_held": 5})
    sched.update_peer("P", [0, 1])
    shared.worker_exit("P")
    assert "P" in sched._peer_has, "peer removed while one worker is still alive"
    shared.worker_exit("P")
    assert "P" not in sched._peer_has
    print("TEST 5 OK: peer removed only when both workers have exited")

    # ---- 6. a peer dies mid-download: the other peer finishes the job ------
    start_seeder(19407, "--die-after", "60")
    start_seeder(19408)
    ok, base, out = run("t6", [peer(19407), peer(19408)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    dropped = [e for e in events(base, "t6", "PEER_DROPPED") if e["d"]["peer"] == "s19407"]
    assert len(dropped) == 1, "dead peer must be dropped exactly once"
    print("TEST 6 OK: peer crashed after 60 chunks, dropped once, download finished from the other peer")

    # ---- 7. resume: valid chunks kept, a corrupt saved chunk is discarded --
    base = new_peer("t7")
    with open(os.path.join(DATA, "testfile.bin"), "rb") as f:
        for n in range(40):
            chunk_store.save_chunk(n, f.read(CHUNK_SIZE))
    chunk_store.save_chunk(50, b"\x01" * CHUNK_SIZE)             # wrong content
    out = os.path.join(base, "out.bin")
    assert download.run_download(manifest, [peer(19401)], "t7", out)
    assert file_hash(out) == ORIGINAL_HASH
    assert events(base, "t7", "DOWNLOAD_START")[0]["d"]["already_have"] == 40
    discarded = events(base, "t7", "CHUNK_DISCARDED")
    assert [e["d"]["chunk"] for e in discarded] == [50]
    assert len(events(base, "t7", "CHUNK_RECEIVED")) == NUM_CHUNKS - 40
    # calling it again with the same manifest and output is safe
    assert download.run_download(manifest, [peer(19401)], "t7", out) is True
    assert file_hash(out) == ORIGINAL_HASH
    print("TEST 7 OK: resume kept 40 valid chunks, discarded the corrupt one, repeat call is safe")

    # ---- 8. manifest validation --------------------------------------------
    download.check_manifest(manifest)
    def mutated(fn):
        m = json.loads(json.dumps(manifest)); fn(m); return m
    bad_manifests = {
        "wrong hash algorithm": mutated(lambda m: m.update(hash_algorithm="md5")),
        "wrong chunk size": mutated(lambda m: m.update(chunk_size=1024)),
        "wrong file size": mutated(lambda m: m.update(file_size=5)),
        "wrong num_chunks": mutated(lambda m: m.update(num_chunks=255)),
        "missing chunk entry": mutated(lambda m: m["chunks"].pop()),
        "bad chunk hash": mutated(lambda m: m["chunks"][3].update(hash="zz" * 32)),
        "bad chunk index": mutated(lambda m: m["chunks"][3].update(index=4)),
        "bad chunk size": mutated(lambda m: m["chunks"][3].update(size=1)),
        "bad file_hash": mutated(lambda m: m.update(file_hash="abc")),
        "not a dict": [],
    }
    for label, bad in bad_manifests.items():
        expect_value_error(download.check_manifest, bad)
        base = new_peer("t8")
        expect_value_error(download.run_download, bad, [peer(19401)], "t8",
                           os.path.join(base, "o.bin"))
        assert chunk_store.list_chunks() == [], f"{label}: chunks saved for a bad manifest"
    print(f"TEST 8 OK: {len(bad_manifests)} kinds of bad manifest rejected before anything is saved")

    # ---- 9. file_name in the manifest and unsafe peer ids are ignored ------
    evil = json.loads(json.dumps(manifest)); evil["file_name"] = "../../evil.bin"
    base = new_peer("t9")
    ok = download.run_download(evil, [peer(19401)], "t9")        # default output path
    out = os.path.join(DATA, "t9", "testfile.bin")
    assert ok and os.path.exists(out) and file_hash(out) == ORIGINAL_HASH
    assert not os.path.exists(os.path.join(ROOT, "..", "evil.bin"))
    assert not os.path.exists(os.path.join(ROOT, "evil.bin"))
    shutil.rmtree(os.path.join(DATA, "t9"), ignore_errors=True)
    for unsafe in ("../x", "a/b", "..", "", "x y", "a\\b"):
        expect_value_error(download.run_download, manifest, [peer(19401)], unsafe)
    print("TEST 9 OK: output name comes from settings.FILE_NAME, unsafe peer ids rejected")

    # ---- 10. transient failures do not kill the only source ----------------
    flaky = SimplePeer(19409, fail_first=4); flaky.start()
    ok, base, out = run("t10", [peer(19409)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert len(events(base, "t10", "CHUNK_FAILED")) >= 3
    assert not events(base, "t10", "PEER_DROPPED"), "sole source dropped after 4 transient failures"
    assert events(base, "t10", "PEER_BACKOFF"), "expected a backoff for the only source"
    print("TEST 10 OK: 4 failures in a row from the ONLY source -> backoff, not dropped, finished")

    # ---- 11. a dead sole source gives up in bounded time -------------------
    p = start_seeder(19410, "--die-after", "10")
    t0 = time.time()
    ok, base, out = run("t11", [peer(19410)])
    assert ok is False and time.time() - t0 < 30
    assert len(chunk_store.list_chunks()) == 10
    assert events(base, "t11", "PEER_DROPPED") and events(base, "t11", "DOWNLOAD_FAILED")
    # a sole source that is not even running is bounded too
    download.HAVE_REFRESH_INTERVAL = 0.1
    t0 = time.time()
    ok, base, out = run("t11b", [peer(19499)])                   # nothing listens there
    download.HAVE_REFRESH_INTERVAL = 2
    assert ok is False and time.time() - t0 < 30
    print("TEST 11 OK: dead sole source -> download ends with a clear failure, no endless loop")

    # ---- 12. cancellation keeps verified chunks and assembles nothing ------
    start_seeder(19411, "--delay", "0.05")
    stop = threading.Event()
    threading.Timer(1.0, stop.set).start()
    t0 = time.time()
    ok, base, out = run("t12", [peer(19411)], stop_event=stop)
    assert ok is False and time.time() - t0 < 8
    held = chunk_store.list_chunks()
    assert 0 < len(held) < NUM_CHUNKS and not os.path.exists(out)
    entries = {c["index"]: c for c in manifest["chunks"]}
    assert all(download.chunk_ok(entries[n], chunk_store.get_chunk(n), "sha256") for n in held)
    assert events(base, "t12", "DOWNLOAD_CANCELLED")
    # resume on the SAME chunk folder: the verified chunks are kept and reused
    out2 = os.path.join(base, "out2.bin")
    assert download.run_download(manifest, [peer(19401)], "t12", out2) is True
    assert file_hash(out2) == ORIGINAL_HASH
    assert events(base, "t12", "DOWNLOAD_START")[-1]["d"]["already_have"] == len(held)
    print(f"TEST 12 OK: cancelled with {len(held)} verified chunks kept, nothing assembled, rerun resumed")

    # ---- 13. HAVE validation ------------------------------------------------
    for i, bad_have in enumerate(("oops", 5, {"a": 1}, "0,1,2")):
        fake = SimplePeer(19430 + i, have_reply=bad_have); fake.start()
        expect_value_error(download.get_have, peer(19430 + i))
    weird = SimplePeer(19420, have_reply=[0, True, -1, 999, "3", 1.5, 7, None]); weird.start()
    assert download.get_have(peer(19420)) == {0, 7}
    print("TEST 13 OK: HAVE must be a list; bools, floats, strings and out-of-range ids are ignored")

    # ---- 14. a new peer appears while downloading (tracker polling) --------
    polls = []
    def refresh():
        polls.append(1)
        return [peer(19405, 128)] + ([peer(19406, 128)] if len(polls) >= 2 else [])
    ok, base, out = run("t14", [peer(19405, 128)], refresh_peers=refresh)
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert [e["d"]["peer"] for e in events(base, "t14", "PEER_ADDED")] == ["s19406"]
    print("TEST 14 OK: second half-holder joined mid-download via tracker polling")

    # ---- 15. start_download() through a (fake) tracker, with stop_event ----
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 19419)); srv.listen(5); asked = []
    def tracker():
        while True:
            c, _ = srv.accept(); h, _ = M.receive_message(c); asked.append(h)
            M.send_message(c, {"type": "PEER_LIST", "peers": [
                {"peer_id": "ghost", "host": "127.0.0.1", "port": 19498, "chunks_held": 0},
                peer(19401)]})
            c.close()
    threading.Thread(target=tracker, daemon=True).start()
    base = new_peer("t15")
    out = os.path.join(base, "o.bin")
    assert download.start_download(manifest, ("127.0.0.1", 19419), peer_id="t15", output_path=out,
                                   stop_event=threading.Event()) is True
    assert download.start_download(manifest, "127.0.0.1:19419", "t15", out) is True
    assert asked[0]["type"] == "GET_PEERS" and asked[0]["peer_id"] == "t15"
    print("TEST 15 OK: start_download via tracker (tuple and 'host:port', with and without stop_event)")

    print("ALL DOWNLOAD TESTS PASSED")

finally:
    for p in processes:
        p.kill()
    time.sleep(0.5)
    for folder in glob.glob(os.path.join(DATA, "dummy*")) + temp_dirs:
        shutil.rmtree(folder, ignore_errors=True)
