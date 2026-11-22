"""tests/test_swarm.py

Whole-system tests: the REAL tracker code and REAL peer processes
(tests/swarm_peer.py runs peer.peer.Peer), 1 seeder + 3 downloaders, all on
127.0.0.1 with temporary data and log folders. Needs data/testfile.bin and
data/manifest.json (tools/make_test_file.py, tools/make_manifest.py).

    python -m unittest tests.test_swarm -v        (about 1-2 minutes)

The tracker's own handlers (tracker.handle_client, tracker.cleanup_loop) run
in this process behind a listener bound to 127.0.0.1 only, so nothing is
exposed on the LAN by the tracker. The seeder serves each chunk with a small
delay (SWARM_UPLOAD_DELAY) so a loopback run behaves like a slower network
and downloaders have time to exchange chunks.
"""

import collections
import csv
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import tracker.tracker as tracker_mod
from common.settings import NUM_CHUNKS

DATA = os.path.join(ROOT, "data")
HAVE_DATA = all(os.path.exists(os.path.join(DATA, f)) for f in ("testfile.bin", "manifest.json"))
TRACKER_PORT = 19600
SEED_DELAY = "0.15"          # seconds per chunk served by the seeder
DOWNLOADERS = ("d1", "d2", "d3")


@unittest.skipUnless(HAVE_DATA, "needs data/testfile.bin and data/manifest.json")
class TestSwarm(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._print = getattr(tracker_mod, "print", None)
        tracker_mod.print = lambda *a, **k: None         # keep the test output readable
        cls.server = socket.socket()
        cls.server.bind(("127.0.0.1", TRACKER_PORT))
        cls.server.listen(64)

        def accept_loop():
            while True:
                try:
                    conn, addr = cls.server.accept()
                except OSError:
                    return
                threading.Thread(target=tracker_mod.handle_client, args=(conn, addr),
                                 daemon=True).start()

        threading.Thread(target=accept_loop, daemon=True).start()
        threading.Thread(target=tracker_mod.cleanup_loop, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.close()
        if cls._print is None:
            del tracker_mod.print
        else:
            tracker_mod.print = cls._print

    def setUp(self):
        with tracker_mod.peers_lock:
            tracker_mod.peers.clear()
        self.base = tempfile.mkdtemp(prefix="swarm_test_")
        self.data = os.path.join(self.base, "data")
        self.logs = os.path.join(self.base, "logs")
        os.makedirs(self.data)
        os.makedirs(self.logs)
        for name in ("testfile.bin", "manifest.json"):
            src, dst = os.path.join(DATA, name), os.path.join(self.data, name)
            try:
                os.link(src, dst)                        # fast, no 64 MiB copy
            except OSError:
                shutil.copy(src, dst)
        self.procs = {}

    def tearDown(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
        for p in self.procs.values():
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                pass
        shutil.rmtree(self.base, ignore_errors=True)

    # ------------------------------------------------------------ helpers
    def start(self, peer_id, port, seed):
        env = dict(os.environ, SWARM_UPLOAD_DELAY=SEED_DELAY if seed else "0")
        self.procs[peer_id] = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "tests", "swarm_peer.py"), peer_id, str(port),
             "1" if seed else "0", self.data, self.logs, str(TRACKER_PORT)],
            cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def timed_events(self, peer_id, kind=None):
        """[(timestamp, details), ...] from logs/<peer_id>.csv"""
        path = os.path.join(self.logs, f"{peer_id}.csv")
        try:
            with open(path, newline="", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        except OSError:
            return []
        out = []
        for r in rows:
            if kind is None or r["event_type"] == kind:
                try:
                    out.append((float(r["timestamp"]), json.loads(r["details"])))
                except (ValueError, TypeError):
                    pass                                 # row being written
        return out

    def events(self, peer_id, kind=None):
        return [d for _, d in self.timed_events(peer_id, kind)]

    def wait_until(self, condition, timeout, what):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if condition():
                return
            time.sleep(0.2)
        self.fail(f"timed out after {timeout} s waiting for: {what}")

    def finished(self, d):
        return bool(self.events(d, "DOWNLOAD_COMPLETE") or self.events(d, "DOWNLOAD_FAILED"))

    def start_swarm(self, seed_port, first_downloader_port):
        self.start("seed", seed_port, True)
        self.wait_until(lambda: self.events("seed", "REGISTERED"), 60, "seeder registered")
        for i, d in enumerate(DOWNLOADERS):
            self.start(d, first_downloader_port + i, False)

    def check_all_complete(self):
        for d in DOWNLOADERS:
            self.assertFalse(self.events(d, "DOWNLOAD_FAILED"), f"{d} failed: {self.events(d, 'DOWNLOAD_FAILED')}")
            done = self.events(d, "DOWNLOAD_COMPLETE")
            self.assertTrue(done and done[-1]["file_hash_ok"], f"{d} did not complete with a matching file hash")
            got = [e["chunk"] for e in self.events(d, "CHUNK_RECEIVED")]
            self.assertEqual(sorted(got), list(range(NUM_CHUNKS)), f"{d}: each chunk exactly once")

    def sources(self, d):
        return collections.Counter(e["from"] for e in self.events(d, "CHUNK_RECEIVED"))

    # -------------------------------------------------------------- tests
    def test_downloaders_share_chunks(self):
        """N1: downloaders must serve each other a real share of the file
        (with the old in-order scheduler this was 0-3 chunks of 768)."""
        self.start_swarm(19611, 19621)
        self.wait_until(lambda: all(self.finished(d) for d in DOWNLOADERS), 150, "all downloads finished")
        self.check_all_complete()
        by_source = {d: self.sources(d) for d in DOWNLOADERS}
        from_peers = sum(n for c in by_source.values() for src, n in c.items() if src != "seed")
        total = len(DOWNLOADERS) * NUM_CHUNKS
        print(f"\n  chunks by source: {by_source}  ->  {from_peers}/{total} from other downloaders")
        self.assertGreaterEqual(from_peers / total, 0.20, "downloaders barely shared chunks")
        for d, c in by_source.items():
            self.assertGreater(sum(n for src, n in c.items() if src != "seed"), 0,
                               f"{d} received nothing from other downloaders")
        # N2: a downloader is used as a source soon after it holds its first
        # chunk (immediate heartbeat on count change + 2 s tracker polling).
        # It was ~5 s (up to ~10 s) before.
        delays = {}
        for x in DOWNLOADERS:
            first = self.timed_events(x, "CHUNK_RECEIVED")[0][0]
            for y in DOWNLOADERS:
                if y != x:
                    added = [t for t, e in self.timed_events(y, "PEER_ADDED") if e["peer"] == x]
                    self.assertTrue(added, f"{y} never added {x}")
                    delays[f"{y}<-{x}"] = round(added[0] - first, 1)
        print(f"  first chunk -> used as a source by the others (s): {delays}")
        self.assertLessEqual(max(delays.values()), 4.0, delays)

    def test_seeder_killed_and_restarted_with_same_id(self):
        """C1 + C2 end to end: the seeder dies mid-download (hard kill) and
        comes back 15 s later with the same peer id. Every downloader must
        rediscover it and complete."""
        self.start_swarm(19631, 19641)
        self.wait_until(lambda: len(self.events("d1", "CHUNK_RECEIVED")) >= 40, 60, "d1 has 40 chunks")
        self.procs["seed"].kill()
        self.procs["seed"].wait(10)
        held_at_kill = {d: len(self.events(d, "CHUNK_RECEIVED")) for d in DOWNLOADERS}
        time.sleep(15)
        self.start("seed", 19631, True)                  # same id, same port
        self.wait_until(lambda: all(self.finished(d) for d in DOWNLOADERS), 180, "all downloads finished")
        self.check_all_complete()
        revived = {d: len([e for e in self.events(d, "PEER_REVIVED") if e["peer"] == "seed"])
                   for d in DOWNLOADERS}
        print(f"\n  chunks held when the seeder died: {held_at_kill}; seeder revivals: {revived}")
        self.assertTrue(any(revived.values()), "no downloader revived the returning seeder")

    def test_downloaders_started_before_the_seeder(self):
        """N7: downloaders that start while NO seeder is registered keep
        waiting (default DISCOVERY_TIMEOUT None) and complete once it appears."""
        for i, d in enumerate(DOWNLOADERS):
            self.start(d, 19651 + i, False)
        self.wait_until(lambda: all(self.events(d, "WAITING_FOR_PEERS") for d in DOWNLOADERS),
                        60, "all downloaders waiting for peers")
        time.sleep(15)
        for d in DOWNLOADERS:
            self.assertFalse(self.events(d, "DOWNLOAD_FAILED"), f"{d} gave up while waiting")
        self.start("seed", 19661, True)
        self.wait_until(lambda: all(self.finished(d) for d in DOWNLOADERS), 150, "all downloads finished")
        self.check_all_complete()


if __name__ == "__main__":
    unittest.main()
