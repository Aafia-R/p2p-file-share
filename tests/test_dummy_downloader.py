import contextlib
import csv
import hashlib
import io
import json
import os
import tempfile
import unittest
from collections import Counter

from common.settings import CHUNK_SIZE, FILE_NAME, FILE_SIZE, HASH_ALGO, NUM_CHUNKS
from peer import chunk_store, logger, upload
from tests import dummy_downloader


def make_manifest():
    """Valid manifest for a file of all-zero chunks."""
    zeros_hash = hashlib.new(HASH_ALGO, bytes(CHUNK_SIZE)).hexdigest()
    return {"file_name": FILE_NAME, "file_size": FILE_SIZE, "chunk_size": CHUNK_SIZE,
            "num_chunks": NUM_CHUNKS, "hash_algorithm": HASH_ALGO, "file_hash": "0" * 64,
            "chunks": [{"index": i, "size": CHUNK_SIZE, "hash": zeros_hash}
                       for i in range(NUM_CHUNKS)]}


def run_tool(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = dummy_downloader.main(list(argv))
    return code, out.getvalue() + err.getvalue()


class TestDummyDownloader(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.logs = os.path.join(self.tmp.name, "logs")
        # keeps the upload server's own log rows out of the repo's logs/ folder
        logger.init_logger("test_dd_peer", self.logs)
        chunk_store.set_folder(os.path.join(self.tmp.name, "chunks"))
        self.manifest_path = os.path.join(self.tmp.name, "manifest.json")
        with open(self.manifest_path, "w", encoding="utf-8") as f:
            json.dump(make_manifest(), f)
        self.server = None

    def tearDown(self):
        if self.server:
            self.server.stop()
        self.tmp.cleanup()

    def serve(self, good=range(10), bad=()):
        """Start an upload server holding `good` chunks (right content) and `bad`
        chunks (wrong content). Returns its host:port."""
        for n in good:
            chunk_store.save_chunk(n, bytes(CHUNK_SIZE))
        for n in bad:
            chunk_store.save_chunk(n, b"wrong bytes")
        self.server = upload.start_upload_server(
            0, manifest_path=self.manifest_path, host="127.0.0.1")
        return f"127.0.0.1:{self.server.port}"

    def test_all_chunks_ok(self):
        peer = self.serve()
        code, out = run_tool("--peer", peer, "--chunks", "0-9", "--concurrency", "4", "--no-log")
        self.assertEqual(code, 0, out)
        self.assertIn("10 ok, 0 failed", out)

    def test_repeat_runs(self):
        peer = self.serve()
        code, out = run_tool("--peer", peer, "--chunks", "0-9", "--repeat", "2", "--no-log")
        self.assertEqual(code, 0, out)
        self.assertIn("run 2/2", out)
        self.assertIn("all 2 runs", out)

    def test_corrupted_chunk_is_detected(self):
        peer = self.serve(good=[0, 1, 2, 4, 5], bad=[3])
        code, out = run_tool("--peer", peer, "--chunks", "0-5", "--retries", "2", "--no-log")
        self.assertEqual(code, 1, out)
        self.assertIn("1 failed", out)
        self.assertIn("hash_mismatch", out)

    def test_unheld_chunks_skipped_by_default(self):
        peer = self.serve(good=range(5))
        code, out = run_tool("--peer", peer, "--chunks", "0-9", "--no-log")
        self.assertEqual(code, 0, out)
        self.assertIn("5 not held", out)

    def test_ask_all_reports_not_found(self):
        peer = self.serve(good=range(5))
        code, out = run_tool("--peer", peer, "--chunks", "0-9", "--ask-all", "--no-log")
        self.assertEqual(code, 1, out)
        self.assertIn("not_found", out)

    def test_peer_holding_nothing_requested(self):
        peer = self.serve(good=range(5))
        code, out = run_tool("--peer", peer, "--chunks", "100-110", "--no-log")
        self.assertEqual(code, 1, out)

    def test_unreachable_peer_exits_2(self):
        peer = self.serve()
        self.server.stop()
        self.server = None
        code, out = run_tool("--peer", peer, "--timeout", "1", "--no-log")
        self.assertEqual(code, 2, out)

    def test_bad_arguments(self):
        for argv in (["--chunks", "9-2"], ["--chunks", "0-256"], ["--chunks", "abc"],
                     ["--peer", "nohost"], ["--peer", "h:0"], ["--concurrency", "0"],
                     ["--retries", "x"], ["--timeout", "-1"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as cm:
                        dummy_downloader.parse_args(argv)
                self.assertEqual(cm.exception.code, 2)

    def test_log_rows(self):
        peer = self.serve(good=range(5), bad=[5])
        code, out = run_tool("--peer", peer, "--chunks", "0-6", "--ask-all", "--retries", "3",
                             "--log-dir", self.logs, "--id", "dd_test")
        self.assertEqual(code, 1, out)
        with open(os.path.join(self.logs, "dd_test.csv"), newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        self.assertEqual(rows[0], ["timestamp", "peer_id", "event_type", "details"])
        rows = rows[1:]
        names = [r[2] for r in rows]
        self.assertEqual(names.count("CHUNK_RECEIVED"), 5)
        self.assertEqual(names.count("DUMMY_START"), 1)
        self.assertEqual(names.count("DUMMY_COMPLETE"), 1)
        self.assertNotIn("DOWNLOAD_COMPLETE", names)
        failed = Counter(json.loads(r[3])["chunk"] for r in rows if r[2] == "CHUNK_FAILED")
        self.assertEqual(failed[5], 3)        # wrong content: retried up to --retries
        self.assertEqual(failed[6], 1)        # not_found: asking again cannot help
        received = json.loads(next(r[3] for r in rows if r[2] == "CHUNK_RECEIVED"))
        self.assertEqual(set(received), {"chunk", "from", "bytes", "seconds"})


if __name__ == "__main__":
    unittest.main()