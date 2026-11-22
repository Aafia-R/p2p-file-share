import copy
import csv
import hashlib
import json
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
from unittest import mock

from common import messages as M
from common.settings import CHUNK_SIZE, FILE_NAME, FILE_SIZE, HASH_ALGO, NUM_CHUNKS
from peer import chunk_store, logger, peer as peer_mod

_GOOD = None


def good_manifest():
    """A valid manifest for a file made of NUM_CHUNKS all-zero chunks."""
    global _GOOD
    if _GOOD is None:
        zeros = bytes(CHUNK_SIZE)
        whole = hashlib.new(HASH_ALGO)
        for _ in range(NUM_CHUNKS):
            whole.update(zeros)
        chunk_hash = hashlib.new(HASH_ALGO, zeros).hexdigest()
        _GOOD = {
            "file_name": FILE_NAME, "file_size": FILE_SIZE, "chunk_size": CHUNK_SIZE,
            "num_chunks": NUM_CHUNKS, "hash_algorithm": HASH_ALGO,
            "file_hash": whole.hexdigest(),
            "chunks": [{"index": i, "size": CHUNK_SIZE, "hash": chunk_hash}
                       for i in range(NUM_CHUNKS)],
        }
    return copy.deepcopy(_GOOD)


def write_seed_file(path, byte=0, chunks=NUM_CHUNKS):
    block = bytes([byte]) * CHUNK_SIZE
    with open(path, "wb") as f:
        for _ in range(chunks):
            f.write(block)


def write_manifest(path, manifest=None):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(manifest or good_manifest(), f)


def log_events(log_dir, peer_id):
    with open(os.path.join(log_dir, f"{peer_id}.csv"), newline="", encoding="utf-8") as f:
        return [(r[2], r[3]) for r in list(csv.reader(f))[1:]]


def wait_for(predicate, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return False


class FakeTracker:
    """Speaks the real tracker messages and records what it sees."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.sock.settimeout(0.2)
        self.address = self.sock.getsockname()
        self.events = []
        self.registered = False
        self.reject_register = False          # True: answer REGISTER with ERROR bad_request
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def forget(self):
        with self._lock:
            self.registered = False

    def of(self, kind):
        with self._lock:
            return [info for k, info in self.events if k == kind]

    def kinds(self):
        with self._lock:
            return [k for k, _ in self.events]

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                self._handle(conn)
            except (OSError, ValueError):
                pass
            finally:
                conn.close()

    def _probe(self, port):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=2).close()
            return True
        except OSError:
            return False

    def _handle(self, conn):
        conn.settimeout(3)
        header, _ = M.receive_message(conn)
        kind = header["type"]
        if kind == M.REGISTER:
            info = {"header": header,
                    "upload_reachable": self._probe(header["port"]),
                    "chunks_at_register": len(chunk_store.list_chunks())}
            with self._lock:
                self.events.append(("REGISTER", info))
                if not self.reject_register:
                    self.registered = True
            if self.reject_register:
                M.send_message(conn, {"type": M.ERROR, "reason": "bad_request"})
            else:
                M.send_message(conn, {"type": M.REGISTER_ACK})
        elif kind == M.HEARTBEAT:
            with self._lock:
                self.events.append(("HEARTBEAT", header))
        elif kind == M.GET_PEERS:
            with self._lock:
                self.events.append(("GET_PEERS", header))
                known = self.registered
            if known:
                M.send_message(conn, {"type": M.PEER_LIST, "peers": []})
            else:
                M.send_message(conn, {"type": M.ERROR, "reason": "unknown_peer"})


class TestValidationAndStorage(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_valid_ids(self):
        for ok in ("peer1", "Peer_2", "a-b", "X" * 64):
            self.assertEqual(peer_mod.validate_peer_id(ok), ok)

    def test_invalid_ids(self):
        for bad in ("", "../x", "a/b", "a\\b", "..", "a.b", "peer 1", "peer1\n",
                    "x" * 65, None, 5):
            with self.subTest(peer_id=bad):
                with self.assertRaises(ValueError):
                    peer_mod.validate_peer_id(bad)

    def test_chunk_dir_inside_data_dir(self):
        d = peer_mod.peer_chunk_dir("peer1", self.data)
        self.assertEqual(os.path.normcase(d), os.path.normcase(
            os.path.join(os.path.realpath(self.data), "peer1", "chunks")))

    def test_unsafe_id_never_touches_filesystem(self):
        with self.assertRaises(ValueError):
            peer_mod.prepare_storage("../x", fresh=True, data_dir=self.data)
        with self.assertRaises(ValueError):
            peer_mod.Peer("../x", 0, data_dir=self.data)

    def test_independent_storage(self):
        peer_mod.prepare_storage("peer1", data_dir=self.data)
        chunk_store.save_chunk(1, b"one")
        peer_mod.prepare_storage("peer2", data_dir=self.data)
        self.assertEqual(chunk_store.list_chunks(), [])
        chunk_store.save_chunk(2, b"two")
        peer_mod.prepare_storage("peer1", data_dir=self.data)
        self.assertEqual(chunk_store.list_chunks(), [1])

    def test_fresh_clears_only_own_files(self):
        for pid in ("peer1", "peer2"):
            peer_mod.prepare_storage(pid, data_dir=self.data)
            chunk_store.save_chunk(1, pid.encode())
            for name in ("manifest.json", FILE_NAME, "notes.txt"):
                with open(os.path.join(self.data, pid, name), "w") as f:
                    f.write(pid)
        shared = [os.path.join(self.data, FILE_NAME), os.path.join(self.data, "manifest.json")]
        for path in shared:
            with open(path, "w") as f:
                f.write("shared")

        peer_mod.prepare_storage("peer1", fresh=True, data_dir=self.data)
        self.assertEqual(chunk_store.list_chunks(), [])                      # peer1 cleared
        self.assertFalse(os.path.exists(os.path.join(self.data, "peer1", "manifest.json")))
        self.assertFalse(os.path.exists(os.path.join(self.data, "peer1", FILE_NAME)))
        self.assertTrue(os.path.exists(os.path.join(self.data, "peer1", "notes.txt")))

        peer_mod.prepare_storage("peer2", data_dir=self.data)
        self.assertEqual(chunk_store.list_chunks(), [1])                     # peer2 untouched
        for name in ("manifest.json", FILE_NAME):
            self.assertTrue(os.path.exists(os.path.join(self.data, "peer2", name)))
        for path in shared:                                                  # shared data untouched
            self.assertTrue(os.path.exists(path))

    def test_normal_restart_keeps_chunks(self):
        peer_mod.prepare_storage("peer1", data_dir=self.data)
        chunk_store.save_chunk(5, b"keep")
        peer_mod.prepare_storage("peer1", data_dir=self.data)
        self.assertEqual(chunk_store.list_chunks(), [5])


class TestManifestValidation(unittest.TestCase):
    def test_good_manifest_passes(self):
        peer_mod.validate_manifest(good_manifest())

    def test_bad_manifests_rejected(self):
        def mutate(fn):
            m = good_manifest()
            fn(m)
            return m

        bad = {
            "not a dict": [],
            "num_chunks": mutate(lambda m: m.update(num_chunks=255)),
            "chunk_size": mutate(lambda m: m.update(chunk_size=1024)),
            "hash_algorithm": mutate(lambda m: m.update(hash_algorithm="md5")),
            "file_size": mutate(lambda m: m.update(file_size=1)),
            "file_hash short": mutate(lambda m: m.update(file_hash="abc")),
            "file_hash missing": mutate(lambda m: m.pop("file_hash")),
            "too few chunks": mutate(lambda m: m["chunks"].pop()),
            "chunks not list": mutate(lambda m: m.update(chunks="x")),
            "entry not dict": mutate(lambda m: m["chunks"].__setitem__(3, "x")),
            "wrong index": mutate(lambda m: m["chunks"][3].update(index=4)),
            "wrong size": mutate(lambda m: m["chunks"][3].update(size=10)),
            "short hash": mutate(lambda m: m["chunks"][3].update(hash="abcd")),
            "uppercase hash": mutate(lambda m: m["chunks"][3].update(hash="A" * 64)),
            "non-hex hash": mutate(lambda m: m["chunks"][3].update(hash="g" * 64)),
            "missing hash": mutate(lambda m: m["chunks"][3].pop("hash")),
        }
        for name, manifest in bad.items():
            with self.subTest(case=name):
                with self.assertRaises(ValueError):
                    peer_mod.validate_manifest(manifest)


class TestSeedValidation(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = self.tmp.name
        peer_mod.prepare_storage("seed", data_dir=self.data)

    def tearDown(self):
        self.tmp.cleanup()

    def test_missing_manifest(self):
        write_seed_file(os.path.join(self.data, FILE_NAME))
        with self.assertRaisesRegex(peer_mod.StartupError, "manifest not found"):
            peer_mod.import_seed_file(self.data)

    def test_invalid_manifest(self):
        write_seed_file(os.path.join(self.data, FILE_NAME))
        bad = good_manifest()
        bad["num_chunks"] = 255
        write_manifest(os.path.join(self.data, "manifest.json"), bad)
        with self.assertRaisesRegex(peer_mod.StartupError, "bad manifest"):
            peer_mod.import_seed_file(self.data)

    def test_missing_seed_file(self):
        write_manifest(os.path.join(self.data, "manifest.json"))
        with self.assertRaisesRegex(peer_mod.StartupError, "not found"):
            peer_mod.import_seed_file(self.data)

    def test_truncated_seed_file(self):
        write_manifest(os.path.join(self.data, "manifest.json"))
        write_seed_file(os.path.join(self.data, FILE_NAME), chunks=3)
        with self.assertRaisesRegex(peer_mod.StartupError, "bytes"):
            peer_mod.import_seed_file(self.data)

    def test_seed_file_hash_mismatch(self):
        write_manifest(os.path.join(self.data, "manifest.json"))
        write_seed_file(os.path.join(self.data, FILE_NAME), byte=1)   # right size, wrong content
        with self.assertRaisesRegex(peer_mod.StartupError, "file_hash"):
            peer_mod.import_seed_file(self.data)
        self.assertEqual(chunk_store.list_chunks(), [])               # nothing imported

    def test_verify_stored_chunks(self):
        manifest = good_manifest()
        with self.assertRaisesRegex(peer_mod.StartupError, "missing"):
            peer_mod.verify_stored_chunks(manifest)
        chunk_store.save_chunk(0, b"not the right bytes")
        with self.assertRaisesRegex(peer_mod.StartupError, "does not match"):
            peer_mod.verify_stored_chunks(manifest)


class TestResumeCheck(unittest.TestCase):
    """check_resumed_chunks / load_saved_manifest, without any peer running."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = self.tmp.name
        self.chunk_dir = peer_mod.prepare_storage("dl1", data_dir=self.data)
        self.manifest_path = os.path.join(self.data, "dl1", "manifest.json")

    def tearDown(self):
        self.tmp.cleanup()

    def fake_delete(self, n):
        os.remove(os.path.join(self.chunk_dir, f"chunk_{n}.bin"))

    def test_only_present_chunks_are_checked(self):
        chunk_store.save_chunk(1, bytes(CHUNK_SIZE))
        chunk_store.save_chunk(7, bytes(CHUNK_SIZE))
        # a partial download is fine: the other 254 chunks are simply not there yet
        self.assertEqual(peer_mod.check_resumed_chunks(good_manifest()), (2, []))

    def test_bad_chunk_deleted_when_delete_chunk_exists(self):
        chunk_store.save_chunk(3, b"wrong bytes")
        chunk_store.save_chunk(4, bytes(CHUNK_SIZE))
        with mock.patch.object(chunk_store, "delete_chunk", self.fake_delete, create=True):
            result = peer_mod.check_resumed_chunks(good_manifest())
        self.assertEqual(result, (2, [3]))
        self.assertEqual(chunk_store.list_chunks(), [4])

    def test_bad_chunk_without_delete_chunk_gives_clear_error(self):
        chunk_store.save_chunk(3, b"wrong bytes")
        with mock.patch.object(chunk_store, "delete_chunk", None, create=True):
            with self.assertRaisesRegex(peer_mod.StartupError, "delete_chunk"):
                peer_mod.check_resumed_chunks(good_manifest())

    def test_delete_chunk_that_does_not_delete_is_reported(self):
        chunk_store.save_chunk(3, b"wrong bytes")
        with mock.patch.object(chunk_store, "delete_chunk", lambda n: None, create=True):
            with self.assertRaisesRegex(peer_mod.StartupError, "still in storage"):
                peer_mod.check_resumed_chunks(good_manifest())

    def test_delete_chunk_that_raises_is_reported(self):
        chunk_store.save_chunk(3, b"wrong bytes")

        def broken(n):
            raise PermissionError("locked")

        with mock.patch.object(chunk_store, "delete_chunk", broken, create=True):
            with self.assertRaisesRegex(peer_mod.StartupError, "delete_chunk"):
                peer_mod.check_resumed_chunks(good_manifest())

    def test_load_saved_manifest(self):
        self.assertEqual(peer_mod.load_saved_manifest("dl1", self.data), (None, None))
        write_manifest(self.manifest_path)
        manifest, discarded = peer_mod.load_saved_manifest("dl1", self.data)
        self.assertEqual(manifest, good_manifest())
        self.assertIsNone(discarded)

    def test_corrupt_saved_manifest_is_deleted(self):
        for text in ("{oops", json.dumps({"num_chunks": 5}), ""):
            with self.subTest(text=text):
                with open(self.manifest_path, "w", encoding="utf-8") as f:
                    f.write(text)
                manifest, discarded = peer_mod.load_saved_manifest("dl1", self.data)
                self.assertIsNone(manifest)
                self.assertTrue(discarded)
                self.assertFalse(os.path.exists(self.manifest_path))


class TestTransientErrors(unittest.TestCase):
    def test_classification(self):
        yes = [OSError("x"), ConnectionError("x"), ConnectionRefusedError(),
               socket.timeout("x"), RuntimeError("tracker refused GET_PEERS: unknown_peer")]
        no = [ValueError("manifest mismatch"), RuntimeError("peer refused HAVE: x"),
              KeyError("x"), TypeError("x")]
        for exc in yes:
            with self.subTest(exc=repr(exc)):
                self.assertTrue(peer_mod.is_transient_download_error(exc))
        for exc in no:
            with self.subTest(exc=repr(exc)):
                self.assertFalse(peer_mod.is_transient_download_error(exc))


class TestPeerWithFakeTracker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = tempfile.mkdtemp()
        write_seed_file(os.path.join(cls.data, FILE_NAME))
        write_manifest(os.path.join(cls.data, "manifest.json"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.data, ignore_errors=True)

    def setUp(self):
        self.tracker = FakeTracker()
        self.logs = tempfile.TemporaryDirectory()
        self.peers = []
        self.n = 0

    def tearDown(self):
        for p in self.peers:
            p.shutdown()
        self.tracker.close()
        self.logs.cleanup()

    def make_peer(self, **kw):
        self.n += 1
        opts = dict(peer_id=f"t{id(self) % 100000}_{self.n}", port=0, seed=True,
                    fresh=True, tracker_address=self.tracker.address,
                    data_dir=self.data, log_dir=self.logs.name)
        opts.update(kw)
        p = peer_mod.Peer(**opts)
        self.peers.append(p)
        return p

    def test_registration_order_and_fields(self):
        p = self.make_peer()
        p.start()
        reg = self.tracker.of("REGISTER")
        self.assertEqual(len(reg), 1)
        self.assertTrue(reg[0]["upload_reachable"])                  # server was up first
        self.assertEqual(reg[0]["chunks_at_register"], NUM_CHUNKS)   # import finished first
        self.assertEqual(reg[0]["header"]["port"], p.server.port)
        self.assertTrue(reg[0]["header"]["is_seed"])
        self.assertNotIn("advertise_host", reg[0]["header"])

    def test_advertise_host_sent_only_when_set(self):
        p = self.make_peer(advertise_host="127.0.0.1")
        p.start()
        self.assertEqual(self.tracker.of("REGISTER")[0]["header"]["advertise_host"], "127.0.0.1")

    def test_register_bad_request_hint(self):
        self.tracker.reject_register = True
        p = self.make_peer(advertise_host="127.0.0.1")
        with self.assertRaisesRegex(peer_mod.StartupError, "PEER_HOST"):
            p.start()
        self.assertEqual(len(self.tracker.of("REGISTER")), 1)        # refusal is not retried

    def test_heartbeat_reports_real_chunk_count(self):
        with mock.patch.object(peer_mod, "HEARTBEAT_INTERVAL", 0.2):
            p = self.make_peer()
            p.start()
            self.assertTrue(wait_for(lambda: self.tracker.of("HEARTBEAT")))
        self.assertEqual(self.tracker.of("HEARTBEAT")[0]["chunks_held"], NUM_CHUNKS)

    def test_reregisters_when_tracker_forgets_peer(self):
        with mock.patch.object(peer_mod, "TRACKER_CHECK_INTERVAL", 0.2):
            p = self.make_peer()
            p.start()
            self.assertEqual(len(self.tracker.of("REGISTER")), 1)
            self.tracker.forget()
            self.assertTrue(wait_for(lambda: len(self.tracker.of("REGISTER")) == 2))

    def test_check_tracker_once(self):
        p = self.make_peer()
        p.start()
        self.assertTrue(p.check_tracker_once())                      # known: no new REGISTER
        self.assertEqual(len(self.tracker.of("REGISTER")), 1)
        self.tracker.forget()
        self.assertTrue(p.check_tracker_once())
        self.assertEqual(len(self.tracker.of("REGISTER")), 2)

    def test_reregistration_sends_immediate_heartbeat(self):
        with mock.patch.object(peer_mod, "HEARTBEAT_INTERVAL", 1000):   # no periodic heartbeats
            p = self.make_peer()
            p.start()
            # the one startup heartbeat (N2); a seeder's count never changes after it
            self.assertTrue(wait_for(lambda: len(self.tracker.of("HEARTBEAT")) == 1))
            self.tracker.forget()
            self.assertTrue(p.check_tracker_once())
            self.assertTrue(wait_for(lambda: len(self.tracker.of("HEARTBEAT")) == 2))
        self.assertEqual(self.tracker.of("HEARTBEAT")[-1]["chunks_held"], NUM_CHUNKS)
        kinds = self.tracker.kinds()
        last_register = len(kinds) - 1 - kinds[::-1].index("REGISTER")
        last_heartbeat = len(kinds) - 1 - kinds[::-1].index("HEARTBEAT")
        self.assertLess(last_register, last_heartbeat)               # heartbeat came after it

    def test_first_heartbeat_is_sent_at_startup(self):
        """N2: the tracker must learn the real chunk count at once, not after
        HEARTBEAT_INTERVAL (it records 0 chunks for a peer until then)."""
        p = self.make_peer()                                         # real HEARTBEAT_INTERVAL (5 s)
        t0 = time.time()
        p.start()
        self.assertTrue(wait_for(lambda: self.tracker.of("HEARTBEAT"), timeout=1.5))
        self.assertLess(time.time() - t0, 1.5)
        self.assertEqual(self.tracker.of("HEARTBEAT")[0]["chunks_held"], NUM_CHUNKS)

    def test_heartbeat_sent_when_chunk_count_changes(self):
        """N2: a downloader that saves a chunk is reported within about
        HEARTBEAT_CHECK_INTERVAL, not HEARTBEAT_INTERVAL."""
        p = self.make_peer(seed=False)                               # downloader, 0 chunks
        with mock.patch.object(peer_mod.download, "get_peer_list", return_value=[]):
            p.start()
            self.assertTrue(wait_for(lambda: self.tracker.of("HEARTBEAT"), timeout=1.5))
            self.assertEqual(self.tracker.of("HEARTBEAT")[0]["chunks_held"], 0)
            chunk_store.save_chunk(7, b"x" * CHUNK_SIZE)
            t0 = time.time()
            self.assertTrue(wait_for(
                lambda: any(h["chunks_held"] == 1 for h in self.tracker.of("HEARTBEAT")), timeout=3))
            self.assertLess(time.time() - t0, 2.5)                   # was up to 5 s before N2
            sent = len(self.tracker.of("HEARTBEAT"))
            time.sleep(2.5)                                          # unchanged count: no extra heartbeat
            self.assertEqual(len(self.tracker.of("HEARTBEAT")), sent)

    def test_startup_failure_never_registers(self):
        empty = tempfile.mkdtemp()
        try:
            p = self.make_peer(data_dir=empty)                       # no manifest, no testfile.bin
            with self.assertRaises(peer_mod.StartupError):
                p.start()
            self.assertEqual(self.tracker.of("REGISTER"), [])
            self.assertIsNone(p.server)
        finally:
            shutil.rmtree(empty, ignore_errors=True)

    def test_graceful_shutdown_keeps_chunks(self):
        p = self.make_peer()
        p.start()
        port = p.server.port
        p.shutdown()
        p.shutdown()                                                 # second call is harmless
        self.assertTrue(all(not t.is_alive() for t in p._loop_threads))
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=2)
        self.assertEqual(len(chunk_store.list_chunks()), NUM_CHUNKS)

    def test_upload_serves_peer_specific_manifest_first(self):
        p = self.make_peer()
        p.start()

        def get_manifest():
            with socket.create_connection(("127.0.0.1", p.server.port), timeout=5) as s:
                M.send_message(s, {"type": M.GET_MANIFEST})
                return json.loads(M.receive_message(s)[1])

        self.assertEqual(get_manifest()["file_hash"], good_manifest()["file_hash"])  # shared fallback
        own = good_manifest()
        own["file_name"] = "peer-specific"
        write_manifest(os.path.join(self.data, p.peer_id, "manifest.json"), own)
        self.assertEqual(get_manifest()["file_name"], "peer-specific")               # own copy first

    # ---- resuming downloader -------------------------------------------------
    def prepare_resume(self, pid, manifest_text=None):
        """Pretend an earlier run left chunk 3 (wrong content), chunk 4 (good) and a manifest."""
        peer_mod.prepare_storage(pid, data_dir=self.data)
        chunk_store.save_chunk(3, b"wrong bytes")
        chunk_store.save_chunk(4, bytes(CHUNK_SIZE))
        path = os.path.join(self.data, pid, "manifest.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(manifest_text if manifest_text is not None else json.dumps(good_manifest()))
        return path

    def upload_start_spy(self, seen):
        real = peer_mod.upload.start_upload_server

        def spy(*args, **kwargs):
            seen["chunks"] = chunk_store.list_chunks()
            return real(*args, **kwargs)

        return spy

    def test_resume_deletes_bad_chunk_before_upload_starts(self):
        pid = "resume_del"
        self.prepare_resume(pid)
        chunk_dir = peer_mod.peer_chunk_dir(pid, self.data)

        def fake_delete(n):
            os.remove(os.path.join(chunk_dir, f"chunk_{n}.bin"))

        seen = {}
        p = self.make_peer(peer_id=pid, seed=False, fresh=False)
        with mock.patch.object(chunk_store, "delete_chunk", fake_delete, create=True), \
             mock.patch.object(peer_mod.upload, "start_upload_server",
                               self.upload_start_spy(seen)):
            p.start()
        self.assertEqual(seen["chunks"], [4])                        # bad chunk gone BEFORE serving
        self.assertEqual(self.tracker.of("REGISTER")[0]["chunks_at_register"], 1)

    def test_resume_without_delete_chunk_fails_before_upload(self):
        pid = "resume_nodel"
        self.prepare_resume(pid)
        seen = {}
        p = self.make_peer(peer_id=pid, seed=False, fresh=False)
        with mock.patch.object(chunk_store, "delete_chunk", None, create=True), \
             mock.patch.object(peer_mod.upload, "start_upload_server",
                               self.upload_start_spy(seen)):
            with self.assertRaisesRegex(peer_mod.StartupError, "delete_chunk"):
                p.start()
        self.assertEqual(seen, {})                                   # upload server never started
        self.assertIsNone(p.server)
        self.assertEqual(self.tracker.of("REGISTER"), [])

    def test_corrupt_saved_manifest_is_discarded_and_chunks_kept(self):
        variants = {"not json": "{oops", "wrong structure": json.dumps({"num_chunks": 5})}
        for name, text in variants.items():
            with self.subTest(case=name):
                pid = "resume_" + name.replace(" ", "_")
                path = self.prepare_resume(pid, manifest_text=text)
                p = self.make_peer(peer_id=pid, seed=False, fresh=False)
                p.start()                                            # must not fail
                self.assertFalse(os.path.exists(path))               # corrupt manifest deleted
                self.assertEqual(chunk_store.list_chunks(), [3, 4])  # chunks accepted provisionally


class TestDownloaderGlue(unittest.TestCase):
    """Discovery, manifest saving and download hand-off, without a tracker."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = os.path.join(self.tmp.name, "data")
        self.logs = os.path.join(self.tmp.name, "logs")
        os.makedirs(self.data)
        peer_mod.prepare_storage("dl1", data_dir=self.data)
        self.peer = peer_mod.Peer("dl1", 0, tracker_address=("127.0.0.1", 1),
                                  data_dir=self.data, log_dir=self.logs)
        logger.init_logger("dl1", self.logs)
        self.peer._logger_ready = True

    def tearDown(self):
        self.tmp.cleanup()

    def events(self, name):
        return [d for n, d in log_events(self.logs, "dl1") if n == name]

    def test_discovery_skips_invalid_manifest(self):
        peers = [{"peer_id": "bad", "host": "h", "port": 1, "chunks_held": 200},
                 {"peer_id": "good", "host": "h", "port": 2, "chunks_held": 100}]
        invalid = good_manifest()
        invalid["chunks"].pop()
        with mock.patch.object(peer_mod.download, "get_peer_list", return_value=peers), \
             mock.patch.object(peer_mod.download, "fetch_manifest",
                               side_effect=[invalid, good_manifest()]):
            result = self.peer._discover_manifest()
        self.assertEqual(result, good_manifest())
        self.assertEqual(len(self.events("MANIFEST_INVALID")), 1)

    def test_discovery_logs_waiting_then_times_out(self):
        with mock.patch.object(peer_mod, "DISCOVERY_TIMEOUT", 0.4), \
             mock.patch.object(peer_mod, "DISCOVERY_RETRY_DELAY", 0.05), \
             mock.patch.object(peer_mod, "WAITING_LOG_INTERVAL", 0.1), \
             mock.patch.object(peer_mod.download, "get_peer_list", return_value=[]):
            with self.assertRaises(RuntimeError):
                self.peer._discover_manifest()
        self.assertGreaterEqual(len(self.events("WAITING_FOR_PEERS")), 2)

    def test_default_discovery_waits_until_a_seeder_appears(self):
        """N7: with the default DISCOVERY_TIMEOUT (None) a downloader started
        before any seeder keeps waiting and picks the seeder up later."""
        self.assertIsNone(peer_mod.DISCOVERY_TIMEOUT)
        seeder = {"peer_id": "seed", "host": "h", "port": 1, "chunks_held": NUM_CHUNKS}
        answers = [[]] * 30 + [[seeder]]                             # 30 empty rounds first
        with mock.patch.object(peer_mod, "DISCOVERY_RETRY_DELAY", 0.02), \
             mock.patch.object(peer_mod, "WAITING_LOG_INTERVAL", 0.1), \
             mock.patch.object(peer_mod.download, "get_peer_list", side_effect=answers) as gpl, \
             mock.patch.object(peer_mod.download, "fetch_manifest", return_value=good_manifest()):
            result = self.peer._discover_manifest()
        self.assertEqual(result, good_manifest())
        self.assertEqual(gpl.call_count, 31)
        self.assertGreaterEqual(len(self.events("WAITING_FOR_PEERS")), 2)

    def test_default_discovery_stops_promptly_on_shutdown(self):
        """N7: waiting without a time limit must never block shutdown."""
        result = {}
        with mock.patch.object(peer_mod, "DISCOVERY_RETRY_DELAY", 0.05), \
             mock.patch.object(peer_mod.download, "get_peer_list", return_value=[]):
            t = threading.Thread(target=lambda: result.update(m=self.peer._discover_manifest()))
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "gave up although no timeout is set")
            self.peer.stop_event.set()
            t.join(2)
        self.assertFalse(t.is_alive())
        self.assertIsNone(result["m"])

    def test_manifest_saved_per_peer_and_overwritten(self):
        first = good_manifest()
        self.peer._save_manifest(first)
        path = os.path.join(self.data, "dl1", "manifest.json")
        with open(path) as f:
            self.assertEqual(json.load(f), first)
        second = good_manifest()
        second["file_name"] = "newer"
        self.peer._save_manifest(second)
        with open(path) as f:
            self.assertEqual(json.load(f)["file_name"], "newer")
        self.assertFalse(os.path.exists(path + ".tmp"))
        self.assertFalse(os.path.exists(os.path.join(self.data, "manifest.json")))  # shared untouched

    def run_download_main(self, fake):
        with mock.patch.object(peer_mod.Peer, "_discover_manifest", return_value=good_manifest()), \
             mock.patch.object(peer_mod.download, "start_download", fake), \
             mock.patch.object(peer_mod, "DOWNLOAD_RETRY_DELAY", 0.01):
            self.peer._download_main()

    def test_stop_event_passed_when_supported(self):
        seen = {}

        def fake(manifest, tracker_address, peer_id, output_path=None, stop_event=None):
            seen["stop_event"] = stop_event
            return False

        self.run_download_main(fake)
        self.assertIs(seen["stop_event"], self.peer.stop_event)

    def test_works_with_start_download_without_stop_event(self):
        seen = {}

        def legacy(manifest, tracker_address, peer_id="x", output_path=None):
            seen["called"] = True
            return False

        self.run_download_main(legacy)                               # must not raise TypeError
        self.assertTrue(seen["called"])

    def test_failure_is_logged_with_reason(self):
        self.run_download_main(lambda *a, **k: False)
        self.assertIs(self.peer.download_ok, False)
        failed = self.events("DOWNLOAD_FAILED")
        self.assertEqual(len(failed), 1)
        self.assertIn("start_download returned False", failed[0])

    def test_transient_error_is_retried_then_succeeds(self):
        chunk_store.save_chunk(5, bytes(CHUNK_SIZE))                 # a valid chunk from "earlier"
        calls = []

        def flaky(manifest, tracker_address, peer_id, output_path=None):
            calls.append(1)
            if len(calls) < 3:
                raise ConnectionError("tracker unreachable")
            with open(output_path, "wb") as f:
                f.truncate(FILE_SIZE)
            return True

        self.run_download_main(flaky)
        self.assertEqual(len(calls), 3)
        self.assertIs(self.peer.download_ok, True)
        attempts = self.events("DOWNLOAD_ATTEMPT_FAILED")
        self.assertEqual(len(attempts), 2)
        self.assertIn('"attempt": 1', attempts[0])
        self.assertIn('"will_retry": true', attempts[0])
        self.assertEqual(self.events("DOWNLOAD_FAILED"), [])
        self.assertIn(5, chunk_store.list_chunks())                  # chunks survive between attempts

    def test_retries_stop_after_all_attempts(self):
        calls = []

        def down(manifest, tracker_address, peer_id, output_path=None):
            calls.append(1)
            raise OSError("peer unreachable")

        self.run_download_main(down)
        self.assertEqual(len(calls), peer_mod.DOWNLOAD_ATTEMPTS)
        attempts = self.events("DOWNLOAD_ATTEMPT_FAILED")
        self.assertEqual(len(attempts), peer_mod.DOWNLOAD_ATTEMPTS)
        self.assertIn('"will_retry": false', attempts[-1])
        self.assertEqual(len(self.events("DOWNLOAD_FAILED")), 1)     # logged once, at the end

    def check_not_retried(self, exc):
        calls = []

        def down(manifest, tracker_address, peer_id, output_path=None):
            calls.append(1)
            raise exc

        self.run_download_main(down)
        self.assertEqual(len(calls), 1)
        failed = self.events("DOWNLOAD_FAILED")
        self.assertEqual(len(failed), 1)
        return failed[0]

    def test_value_error_is_not_retried(self):
        self.assertIn("boom", self.check_not_retried(ValueError("boom")))

    def test_non_tracker_runtime_error_is_not_retried(self):
        self.check_not_retried(RuntimeError("peer refused HAVE: x"))

    def test_no_retry_once_stop_requested(self):
        calls = []

        def down(manifest, tracker_address, peer_id, output_path=None):
            calls.append(1)
            self.peer.stop_event.set()
            raise OSError("down")

        self.run_download_main(down)
        self.assertEqual(len(calls), 1)

    def test_resumed_chunks_rechecked_after_manifest_fetch(self):
        chunk_store.save_chunk(3, b"wrong bytes")
        called = []
        with mock.patch.object(chunk_store, "delete_chunk", None, create=True):
            self.run_download_main(lambda *a, **k: called.append(1) or False)
        self.assertEqual(called, [])                                 # never started downloading
        self.assertIs(self.peer.download_ok, False)
        self.assertIn("delete_chunk", self.events("DOWNLOAD_FAILED")[0])


if __name__ == "__main__":
    unittest.main()