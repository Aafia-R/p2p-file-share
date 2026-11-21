import csv
import os
import tempfile
import threading
import unittest

from peer import logger


def read_rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.reader(f))


class TestLogger(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        logger._peer_id = "unknown"
        logger._log_path = None
        logger._warned = False

    def tearDown(self):
        self.tmp.cleanup()

    def test_csv_created_with_header(self):
        logger.init_logger("peer1", self.dir)
        path = os.path.join(self.dir, "peer1.csv")
        self.assertTrue(os.path.exists(path))
        self.assertEqual(read_rows(path), [logger.FIELDS])

    def test_reinit_does_not_duplicate_header(self):
        logger.init_logger("peer1", self.dir)
        logger.init_logger("peer1", self.dir)
        rows = read_rows(os.path.join(self.dir, "peer1.csv"))
        self.assertEqual(len(rows), 1)

    def test_event_written(self):
        logger.init_logger("peer1", self.dir)
        logger.log_event("CHUNK_RECEIVED", {"chunk": 7, "from": "peer2"})
        rows = read_rows(os.path.join(self.dir, "peer1.csv"))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1][1], "peer1")
        self.assertEqual(rows[1][2], "CHUNK_RECEIVED")
        self.assertEqual(rows[1][3], '{"chunk": 7, "from": "peer2"}')

    def test_multiple_events_in_order(self):
        logger.init_logger("peer1", self.dir)
        for i in range(5):
            logger.log_event("EVENT", {"n": i})
        rows = read_rows(os.path.join(self.dir, "peer1.csv"))
        self.assertEqual(len(rows), 6)
        self.assertEqual([r[3] for r in rows[1:]], [f'{{"n": {i}}}' for i in range(5)])

    def test_threaded_writes_not_corrupted(self):
        logger.init_logger("peer1", self.dir)
        threads = [
            threading.Thread(target=lambda: [logger.log_event("T") for _ in range(20)])
            for _ in range(5)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        rows = read_rows(os.path.join(self.dir, "peer1.csv"))
        self.assertEqual(len(rows), 101)
        self.assertTrue(all(len(r) == 4 for r in rows))

    def test_invalid_peer_ids_rejected(self):
        for bad in ["../evil", "a/b", "a\\b", "", "has space", "x" * 65, "peer.csv"]:
            with self.subTest(peer_id=bad):
                with self.assertRaises(ValueError):
                    logger.init_logger(bad, self.dir)

    def test_write_error_does_not_raise(self):
        logger.init_logger("peer1", self.dir)
        logger._log_path = self.dir  # a directory, so open() fails with OSError
        logger.log_event("SHOULD_NOT_CRASH", {"x": 1})  # must not raise


if __name__ == "__main__":
    unittest.main()