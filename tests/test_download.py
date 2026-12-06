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
    """A tiny fake peer serving data/testfile.bin with scripted misbehaviour.
    hold: chunk ids held, or a function returning them (holdings that change).
    corrupt: chunk ids always sent corrupted. corrupt_times / not_found_times:
    {chunk: n} = corrupt / answer not_found for the first n requests of it."""
    def __init__(self, port, fail_first=0, hold=None, have_reply=None, corrupt=None,
                 corrupt_times=None, not_found_times=None):
        super().__init__(daemon=True)
        self.s = socket.socket()
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(("127.0.0.1", port)); self.s.listen(50)
        self.fail_first, self.hold = fail_first, hold if hold is not None else range(NUM_CHUNKS)
        self.have_reply, self.corrupt = have_reply, corrupt
        self.corrupt_times = dict(corrupt_times or {})
        self.not_found_times = dict(not_found_times or {})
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
            hold = self.hold() if callable(self.hold) else self.hold
            if h["type"] == "HAVE":
                M.send_message(c, {"type": "HAVE",
                                   "chunks": self.have_reply if self.have_reply is not None
                                   else list(hold)})
            elif h["type"] == "REQUEST_CHUNK":
                with self.lock:
                    self.requests += 1
                    fail = self.requests <= self.fail_first
                    n = h["chunk_id"]
                    self.f.seek(n * CHUNK_SIZE); data = self.f.read(CHUNK_SIZE)
                    not_found = self.not_found_times.get(n, 0) > 0 or n not in hold
                    if self.not_found_times.get(n, 0) > 0:
                        self.not_found_times[n] -= 1
                    bad = self.corrupt_times.get(n, 0) > 0
                    if bad:
                        self.corrupt_times[n] -= 1
                if fail:
                    return                      # close without answering
                if not_found:
                    M.send_message(c, {"type": "ERROR", "reason": "not_found"})
                    return
                if bad or (self.corrupt and n in self.corrupt):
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
download.TRACKER_POLL_INTERVAL = 0.3
download.REVIVE_COOLDOWN = 0.5
download.GIVE_UP_COOLDOWN = 0.5
download.NO_PROGRESS_TIMEOUT = 30.0


def wait_for_event(base, name, kind, timeout=60, where=lambda d: True):
    """Wait until the log of `name` has an event of type `kind` matching `where`."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if any(where(e["d"]) for e in events(base, name, kind)):
                return
        except (OSError, ValueError):
            pass                                # log file being written
        time.sleep(0.1)
    raise AssertionError(f"{name}: no {kind} event within {timeout} s")


def run_in_thread(name, peers, **kw):
    """Start a download in a background thread. Returns (thread, result, base, out)."""
    base = new_peer(name)
    out = os.path.join(base, "out.bin")
    result = {}
    def target():
        result["ok"] = download.run_download(manifest, peers, name, out, **kw)
    t = threading.Thread(target=target, daemon=True)
    t.start()
    return t, result, base, out


def max_live_workers(prefix, stop, seen):
    """Sampler: record the highest number of live worker threads of one peer."""
    while not stop.is_set():
        live = sum(1 for t in threading.enumerate() if t.name.startswith(prefix + "#"))
        seen[0] = max(seen[0], live)
        time.sleep(0.005)


def assert_each_chunk_once(base, name):
    """Every chunk was received (and so written) exactly once."""
    got = [e["d"]["chunk"] for e in events(base, name, "CHUNK_RECEIVED")]
    assert sorted(got) == list(range(NUM_CHUNKS)), \
        f"{name}: {len(got)} receipts for {len(set(got))} distinct chunks"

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
    # The healthy seeder is slowed down a little so the download takes a few
    # seconds after the crash: dropping the dead peer needs 3 failed requests,
    # and each refused connection takes ~1-2 s on Windows. Without the delay
    # the download sometimes finished first (flaky "dropped exactly once").
    start_seeder(19408, "--delay", "0.05")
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

    # ---- 16. C1: the only source dies, comes back with the SAME id ---------
    start_seeder(19441, "--die-after", "40")
    src = peer(19441)
    sampler_stop, live = threading.Event(), [0]
    sampler = threading.Thread(target=max_live_workers, args=("s19441", sampler_stop, live))
    sampler.start()
    t, result, base, out = run_in_thread("t16", [src], refresh_peers=lambda: [src])
    try:
        wait_for_event(base, "t16", "PEER_DROPPED", where=lambda d: d["peer"] == "s19441")
        start_seeder(19441)                                  # same id, same address
        t.join(120)
    finally:
        sampler_stop.set(); sampler.join()
    assert result.get("ok") is True and file_hash(out) == ORIGINAL_HASH
    revived = [e for e in events(base, "t16", "PEER_REVIVED") if e["d"]["peer"] == "s19441"]
    assert revived, "returning peer was not revived"
    assert [e["d"]["peer"] for e in events(base, "t16", "PEER_ADDED")] == [], "no duplicate peer entry"
    assert live[0] <= 2, f"{live[0]} live workers for one peer (duplicates)"
    assert_each_chunk_once(base, "t16")
    print(f"TEST 16 OK: source died after 40 chunks, returned with the same id, revived "
          f"{len(revived)}x, never more than 2 workers, every chunk written once")

    # ---- 17. C1: a returning peer is used at its NEW address ---------------
    start_seeder(19442, "--die-after", "40")
    where = {"port": 19442}
    mover = lambda: {"peer_id": "mover", "host": "127.0.0.1", "port": where["port"],
                     "chunks_held": NUM_CHUNKS}
    # The fake tracker lists the peer only while it has an address, like the real
    # tracker after marking it dead. (If it were still listed at the OLD address,
    # it could be revived there first, and as the only source it needs ~20 s of
    # failures before it is dropped again: slow, but not what this test checks.)
    refresh17 = lambda: [mover()] if where["port"] else []
    t, result, base, out = run_in_thread("t17", [mover()], refresh_peers=refresh17)
    wait_for_event(base, "t17", "PEER_DROPPED", where=lambda d: d["peer"] == "mover")
    where["port"] = None                                     # dead: not listed (REVIVE_COOLDOWN > poll wait)
    start_seeder(19443)
    where["port"] = 19443                                    # registered again, at the new port
    t.join(120)
    assert result.get("ok") is True and file_hash(out) == ORIGINAL_HASH
    revived_ports = [e["d"]["port"] for e in events(base, "t17", "PEER_REVIVED")]
    assert revived_ports and set(revived_ports) == {19443}, revived_ports
    assert_each_chunk_once(base, "t17")
    print("TEST 17 OK: peer returned on a new port, revived with the address the tracker reports")

    # ---- 18. C2: a chunk fails all its attempts, then succeeds -------------
    from common.settings import MAX_RETRIES
    flaky5 = SimplePeer(19444, corrupt_times={5: MAX_RETRIES + 1}); flaky5.start()
    ok, base, out = run("t18", [peer(19444)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    fails5 = [e for e in events(base, "t18", "CHUNK_FAILED") if e["d"]["chunk"] == 5]
    assert len(fails5) == MAX_RETRIES + 1 and all(e["d"]["reason"] == "hash_mismatch" for e in fails5)
    assert any(5 in e["d"]["chunks"] and e["d"]["reason"] == "cooldown"
               for e in events(base, "t18", "CHUNKS_RETRIED"))
    assert_each_chunk_once(base, "t18")
    print(f"TEST 18 OK: chunk 5 failed {MAX_RETRIES + 1}x (one more than a round), "
          f"got a new round after the cooldown, then succeeded")

    # ---- 19. C2: a given-up chunk is fetched from a source that appears LATER
    download.GIVE_UP_COOLDOWN = 3600                         # only a NEW source can save chunk 5
    bad5 = SimplePeer(19445, corrupt={5}); bad5.start()
    good = SimplePeer(19446); good.start()
    gave_up = threading.Event()
    def refresh19():
        return [peer(19445)] + ([peer(19446)] if gave_up.is_set() else [])
    t, result, base, out = run_in_thread("t19", [peer(19445)], refresh_peers=refresh19)
    try:
        wait_for_event(base, "t19", "CHUNK_FAILED",
                       where=lambda d: d["chunk"] == 5 and len([e for e in events(base, "t19", "CHUNK_FAILED")
                                                                if e["d"]["chunk"] == 5]) >= MAX_RETRIES)
        gave_up.set()                                        # healthy peer appears only now
        t.join(120)
    finally:
        download.GIVE_UP_COOLDOWN = 0.5
    assert result.get("ok") is True and file_hash(out) == ORIGINAL_HASH
    got5 = [e["d"]["from"] for e in events(base, "t19", "CHUNK_RECEIVED") if e["d"]["chunk"] == 5]
    assert got5 == ["s19446"], got5
    assert any(5 in e["d"]["chunks"] and e["d"]["reason"] == "new source"
               for e in events(base, "t19", "CHUNKS_RETRIED"))
    assert_each_chunk_once(base, "t19")
    print("TEST 19 OK: chunk 5 used all attempts on a corrupting peer, then came from a peer that joined later")

    # ---- 20. C2: stale HAVE ("not_found") does not use up attempts ---------
    stale = SimplePeer(19447, not_found_times={9: MAX_RETRIES + 2}); stale.start()
    ok, base, out = run("t20", [peer(19447)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    nf = [e for e in events(base, "t20", "CHUNK_FAILED") if e["d"]["reason"] == "not_found"]
    assert len(nf) == MAX_RETRIES + 2
    assert not events(base, "t20", "CHUNKS_RETRIED"), "not_found must not exhaust a chunk"
    assert not events(base, "t20", "PEER_BACKOFF") and not events(base, "t20", "PEER_DROPPED")
    assert_each_chunk_once(base, "t20")
    print(f"TEST 20 OK: {MAX_RETRIES + 2} not_found replies for one chunk: no attempt used, no peer penalty")

    # ---- 21. C2: a chunk NO source can deliver still ends, in bounded time -
    download.NO_PROGRESS_TIMEOUT = 4.0
    broken = SimplePeer(19448, corrupt={5}); broken.start()
    t0 = time.time()
    ok, base, out = run("t21", [peer(19448)], refresh_peers=lambda: [peer(19448)])
    elapsed = time.time() - t0
    download.NO_PROGRESS_TIMEOUT = 30.0
    assert ok is False and elapsed < 30, elapsed
    failed = events(base, "t21", "DOWNLOAD_FAILED")[-1]["d"]
    assert "no new chunk" in failed["reason"] and failed["done"] == NUM_CHUNKS - 1, failed
    tries5 = len([e for e in events(base, "t21", "CHUNK_FAILED") if e["d"]["chunk"] == 5])
    rounds = elapsed / download.GIVE_UP_COOLDOWN + 2
    assert MAX_RETRIES <= tries5 <= MAX_RETRIES * rounds, (tries5, rounds)
    assert not os.path.exists(out)
    print(f"TEST 21 OK: undeliverable chunk -> clear failure after {elapsed:.1f} s, "
          f"{tries5} attempts (bounded by rounds, no tight loop)")

    # ---- 22. C1: a known peer that holds nothing yet is used once it has chunks
    first_half = SimplePeer(19449, hold=range(128)); first_half.start()
    t22 = time.time()
    late_half = SimplePeer(19450, hold=lambda: range(128, NUM_CHUNKS) if time.time() - t22 > 3 else [])
    late_half.start()
    ok, base, out = run("t22", [peer(19449, 128), peer(19450, 128)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    from_late = {e["d"]["chunk"] for e in events(base, "t22", "CHUNK_RECEIVED") if e["d"]["from"] == "s19450"}
    assert from_late == set(range(128, NUM_CHUNKS))
    assert_each_chunk_once(base, "t22")
    print("TEST 22 OK: peer with no chunks at first kept its workers and served its half once it had it")

    # ---- 23. N3: connect timeout 3 s, but a pause inside a chunk reply is not fatal
    import struct
    with open(os.path.join(DATA, "testfile.bin"), "rb") as f:
        chunk0 = f.read(CHUNK_SIZE)
    def scripted_peer(port, pause=None, answer=True):
        """Answers one REQUEST_CHUNK for chunk 0: half the reply, `pause` s, the rest.
        answer=False: accept the request but never reply."""
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port)); s.listen(5)
        def serve():
            c, _ = s.accept()
            try:
                M.receive_message(c)
                if not answer:
                    time.sleep(download.CHUNK_READ_TIMEOUT + 5)
                    return
                head = json.dumps({"type": "CHUNK", "chunk_id": 0, "data_length": CHUNK_SIZE}).encode()
                frame = struct.pack("!I", len(head)) + head + chunk0
                c.sendall(frame[:len(frame) // 2]); time.sleep(pause); c.sendall(frame[len(frame) // 2:])
                time.sleep(0.5)
            except OSError:
                pass
            finally:
                c.close(); s.close()
        threading.Thread(target=serve, daemon=True).start()
    # a 5 s pause mid-chunk (longer than REQUEST_TIMEOUT, shorter than CHUNK_READ_TIMEOUT)
    scripted_peer(19451, pause=5)
    t0 = time.time()
    data, reason = download.fetch_chunk(peer(19451), 0)
    assert data == chunk0 and reason is None, reason
    assert 4.5 < time.time() - t0 < download.CHUNK_READ_TIMEOUT
    # a peer that accepts but never answers is still given up on, after CHUNK_READ_TIMEOUT
    scripted_peer(19452, answer=False)
    t0 = time.time()
    data, reason = download.fetch_chunk(peer(19452), 0)
    silent = time.time() - t0
    assert data is None and reason == "timeout", reason
    assert download.CHUNK_READ_TIMEOUT - 0.5 <= silent <= download.CHUNK_READ_TIMEOUT + 2, silent
    # nothing listening: fails fast (refused), the connect timeout is unchanged
    t0 = time.time()
    data, reason = download.fetch_chunk(peer(19453), 0)
    refused = time.time() - t0
    assert data is None and reason in ("connection_error", "timeout")
    assert refused <= download.REQUEST_TIMEOUT + 1.5, refused
    # HAVE (and tracker requests) keep the short REQUEST_TIMEOUT for every read
    hold = socket.socket(); hold.bind(("127.0.0.1", 19454)); hold.listen(5)   # accepts, never replies
    t0 = time.time()
    try:
        download.get_have(peer(19454))
        raise AssertionError("HAVE from a silent peer should time out")
    except socket.timeout:
        pass
    have_wait = time.time() - t0
    hold.close()
    assert have_wait <= download.REQUEST_TIMEOUT + 1, have_wait
    print(f"TEST 23 OK: 5 s pause mid-chunk tolerated; silent peer timed out after {silent:.1f} s; "
          f"closed port failed in {refused:.1f} s; HAVE still times out after {have_wait:.1f} s")

    # ---- 24. a malformed PEER_LIST from the tracker is rejected or filtered, never crashes
    def scripted_tracker(port, reply):
        """Answers one GET_PEERS with the given header."""
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port)); s.listen(5)
        def serve():
            c, _ = s.accept()
            try:
                M.receive_message(c)
                M.send_message(c, reply)
            except OSError:
                pass
            finally:
                c.close(); s.close()
        threading.Thread(target=serve, daemon=True).start()
    good = {"peer_id": "p1", "host": "127.0.0.1", "port": 9101, "chunks_held": 3}
    for port, reply in ((19455, {"type": "PEER_LIST"}),                  # no peers field
                        (19456, {"type": "PEER_LIST", "peers": "p1"})):  # not a list
        scripted_tracker(port, reply)
        expect_value_error(download.get_peer_list, ("127.0.0.1", port), "dl")
    scripted_tracker(19457, {"type": "PEER_LIST", "peers": [
        good, "junk", {"host": "127.0.0.1", "port": 9102, "chunks_held": 1},   # no peer_id
        dict(good, peer_id="p2", port="9102"), dict(good, peer_id="p3", chunks_held=None),
        dict(good, peer_id="p4", port=True), dict(good, peer_id="p5", chunks_held=NUM_CHUNKS + 1)]})
    got = download.get_peer_list(("127.0.0.1", 19457), "dl")
    assert got == [good], got
    print("TEST 24 OK: PEER_LIST without a peers list -> ValueError; malformed records skipped")
    # ---- helper for tests 25-28: a fake peer that serves SEVERAL requests per
    #      connection and counts the TCP connections that carried chunk requests
    def testfile_chunk(n):
        with open(os.path.join(DATA, "testfile.bin"), "rb") as f:
            f.seek(n * CHUNK_SIZE)
            return f.read(CHUNK_SIZE)

    class ReusePeer(threading.Thread):
        """max_per_conn: close the connection after this many replies
        (None = keep serving until the client closes; 1 = old style peer).
        mute_first: the first N chunk requests are answered only after
        late_after seconds (too late: the client has given up by then).
        drop: read a chunk request and close without any reply."""
        def __init__(self, port, max_per_conn=None, mute_first=0, late_after=0.0, drop=False):
            super().__init__(daemon=True)
            self.s = socket.socket()
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.s.bind(("127.0.0.1", port)); self.s.listen(50)
            self.max_per_conn, self.mute_first = max_per_conn, mute_first
            self.late_after, self.drop = late_after, drop
            self.chunk_connections = 0        # connections that carried a REQUEST_CHUNK
            self.lock = threading.Lock()
        def run(self):
            while True:
                c, _ = self.s.accept()
                threading.Thread(target=self.serve, args=(c,), daemon=True).start()
        def serve(self, c):
            replies, counted = 0, False
            try:
                while self.max_per_conn is None or replies < self.max_per_conn:
                    try:
                        h, _ = M.receive_message(c)
                    except (OSError, ValueError):
                        return                # the client closed the connection
                    if h["type"] == "HAVE":
                        M.send_message(c, {"type": "HAVE", "chunks": list(range(NUM_CHUNKS))})
                    elif h["type"] == "REQUEST_CHUNK":
                        with self.lock:
                            if not counted:
                                counted = True
                                self.chunk_connections += 1
                            mute = self.mute_first > 0
                            if mute:
                                self.mute_first -= 1
                        if self.drop:
                            return            # close without answering
                        if mute:
                            time.sleep(self.late_after)
                        n = h["chunk_id"]
                        M.send_message(c, {"type": "CHUNK", "chunk_id": n}, testfile_chunk(n))
                    replies += 1
            except OSError:
                pass                          # e.g. the client is gone when a late reply is sent
            finally:
                c.close()

    # ---- 25. connection reuse: far fewer TCP connections than chunks -------
    reuse = ReusePeer(19460); reuse.start()
    ok, base, out = run("t25", [peer(19460)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert len(events(base, "t25", "CHUNK_RECEIVED")) == NUM_CHUNKS
    assert reuse.chunk_connections <= 4, \
        f"{reuse.chunk_connections} connections for {NUM_CHUNKS} chunks (expected about 2)"
    print(f"TEST 25 OK: {NUM_CHUNKS} chunks over only {reuse.chunk_connections} TCP connection(s) "
          f"(2 workers, one connection each)")

    # ---- 26. a reused connection closed by the server is reopened, NOT a failure
    oldstyle = ReusePeer(19461, max_per_conn=1); oldstyle.start()   # closes after every reply
    conn = download.ChunkConnection("127.0.0.1", 19461)
    data0, reason0 = download.fetch_chunk(peer(19461), 0, conn)
    assert data0 == testfile_chunk(0) and reason0 is None
    time.sleep(0.3)                                          # the server has closed the connection now
    data1, reason1 = download.fetch_chunk(peer(19461), 1, conn)
    assert data1 == testfile_chunk(1) and reason1 is None, reason1   # no failure reported
    assert oldstyle.chunk_connections == 2, oldstyle.chunk_connections
    conn.close()
    # a FRESH connection that is closed before any reply is a real failure (no hidden retry)
    dropper = ReusePeer(19462, drop=True); dropper.start()
    data, reason = download.fetch_chunk(peer(19462), 0)
    assert data is None and reason == "connection_error", reason
    assert dropper.chunk_connections == 1, "a fresh connection must not be retried"
    print("TEST 26 OK: closed reused connection reopened without a failure; "
          "a failing fresh connection is still reported")

    # ---- 27. after a timeout the connection is closed; the next request uses a new one
    old_timeout = download.CHUNK_READ_TIMEOUT
    download.CHUNK_READ_TIMEOUT = 1.0
    try:
        slow = ReusePeer(19463, mute_first=1, late_after=2.5); slow.start()
        conn = download.ChunkConnection("127.0.0.1", 19463)
        t0 = time.time()
        data, reason = download.fetch_chunk(peer(19463), 0, conn)
        assert data is None and reason == "timeout", reason
        assert 0.8 < time.time() - t0 < 2.5
        assert conn.sock is None, "connection must be closed after a timeout"
        assert slow.chunk_connections == 1
        data1, reason1 = download.fetch_chunk(peer(19463), 1, conn)   # the late reply for chunk 0 comes later
        assert data1 == testfile_chunk(1) and reason1 is None, reason1
        assert slow.chunk_connections == 2, "the next request must use a NEW connection"
        conn.close()
    finally:
        download.CHUNK_READ_TIMEOUT = old_timeout
    print("TEST 27 OK: timeout closed the connection; next request used a new one and got the right chunk")

    # ---- 28. an old-style peer (closes after every reply) still gives a complete download
    oldpeer = ReusePeer(19464, max_per_conn=1); oldpeer.start()
    ok, base, out = run("t28", [peer(19464)])
    assert ok and file_hash(out) == ORIGINAL_HASH
    assert not events(base, "t28", "CHUNK_FAILED"), "closed reused connections must not count as failures"
    assert not events(base, "t28", "PEER_DROPPED") and not events(base, "t28", "PEER_BACKOFF")
    assert oldpeer.chunk_connections >= NUM_CHUNKS, oldpeer.chunk_connections
    assert_each_chunk_once(base, "t28")
    print("TEST 28 OK: old-style peer (one reply per connection): correct file, no failures, peer not dropped")

    # ---- 29. a crashed peer (connection RESET) is a failure at once, without a reconnect
    #      attempt (a refused connect takes about 2 s on Windows)
    crash_srv = socket.socket(); crash_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    crash_srv.bind(("127.0.0.1", 19465)); crash_srv.listen(5)
    accepted = []
    def crash_serve():
        c, _ = crash_srv.accept(); accepted.append(c)
        h, _ = M.receive_message(c)
        M.send_message(c, {"type": "CHUNK", "chunk_id": h["chunk_id"]}, testfile_chunk(h["chunk_id"]))
        time.sleep(0.2)
        crash_srv.close()                     # nothing listens any more, like a dead process
        # close with SO_LINGER 0 sends a RESET, which is what a killed process does on Windows
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.close()
    threading.Thread(target=crash_serve, daemon=True).start()
    conn = download.ChunkConnection("127.0.0.1", 19465)
    data0, reason0 = download.fetch_chunk(peer(19465), 0, conn)
    assert data0 == testfile_chunk(0) and reason0 is None, reason0
    time.sleep(0.6)                           # the "crash" has happened by now
    t0 = time.time()
    data1, reason1 = download.fetch_chunk(peer(19465), 1, conn)
    took = time.time() - t0
    assert data1 is None and reason1 == "connection_error", reason1
    assert took < 0.5, f"reset connection reported after {took:.2f} s (a reconnect was tried)"
    assert conn.sock is None and len(accepted) == 1
    print(f"TEST 29 OK: reset (crashed peer) reported as a failure in {took:.3f} s, no reconnect attempt")

    print("ALL DOWNLOAD TESTS PASSED")

finally:
    for p in processes:
        p.kill()
    time.sleep(0.5)
    for folder in glob.glob(os.path.join(DATA, "dummy*")) + temp_dirs:
        shutil.rmtree(folder, ignore_errors=True)
