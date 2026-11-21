import json
import os
import socket
import struct
import tempfile
import threading
import unittest

from common.messages import (
    CHUNK, ERROR, GET_MANIFEST, HAVE, MANIFEST, REQUEST_CHUNK,
    receive_message, send_message,
)
from peer import chunk_store, logger, upload


def request(port, header):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        send_message(s, header)
        return receive_message(s)


class TestUploadServer(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        logger.init_logger("test_upload", os.path.join(self.tmp.name, "logs"))
        chunk_store.set_folder(os.path.join(self.tmp.name, "chunks"))
        chunk_store.save_chunk(3, b"three")
        chunk_store.save_chunk(7, b"seven" * 1000)

        self.manifest_path = os.path.join(self.tmp.name, "manifest.json")
        self.manifest = {"file_name": "testfile.bin", "chunks": []}
        with open(self.manifest_path, "w") as f:
            json.dump(self.manifest, f)

        self.server = upload.start_upload_server(0, manifest_path=self.manifest_path,
                                                 host="127.0.0.1")
        self.port = self.server.port

    def tearDown(self):
        self.server.stop()
        self.tmp.cleanup()

    def test_get_manifest(self):
        header, data = request(self.port, {"type": GET_MANIFEST})
        self.assertEqual(header["type"], MANIFEST)
        self.assertEqual(json.loads(data), self.manifest)

    def test_get_manifest_missing(self):
        os.remove(self.manifest_path)
        header, _ = request(self.port, {"type": GET_MANIFEST})
        self.assertEqual(header["type"], ERROR)
        self.assertEqual(header["reason"], "not_found")

    def test_have_lists_current_chunks(self):
        header, _ = request(self.port, {"type": HAVE})
        self.assertEqual(header["type"], HAVE)
        self.assertEqual(header["chunks"], [3, 7])
        chunk_store.save_chunk(10, b"x")           # new chunk shows up immediately
        header, _ = request(self.port, {"type": HAVE})
        self.assertEqual(header["chunks"], [3, 7, 10])

    def test_request_chunk_held(self):
        header, data = request(self.port, {"type": REQUEST_CHUNK, "chunk_id": 7})
        self.assertEqual(header["type"], CHUNK)
        self.assertEqual(header["chunk_id"], 7)
        self.assertEqual(data, b"seven" * 1000)

    def test_request_chunk_not_held(self):
        header, _ = request(self.port, {"type": REQUEST_CHUNK, "chunk_id": 4})
        self.assertEqual(header["type"], ERROR)
        self.assertEqual(header["reason"], "not_found")

    def test_request_chunk_bad_ids(self):
        for bad in (-1, 256, 10 ** 9, "3", 3.0, True, None):
            with self.subTest(chunk_id=bad):
                header, _ = request(self.port, {"type": REQUEST_CHUNK, "chunk_id": bad})
                self.assertEqual(header["type"], ERROR)
                self.assertEqual(header["reason"], "bad_request")

    def test_request_chunk_missing_field(self):
        header, _ = request(self.port, {"type": REQUEST_CHUNK})
        self.assertEqual(header["reason"], "bad_request")

    def test_unknown_message_type(self):
        header, _ = request(self.port, {"type": "BOGUS"})
        self.assertEqual(header["type"], ERROR)
        self.assertEqual(header["reason"], "bad_request")

    def test_server_survives_garbage_and_early_disconnect(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as s:
            s.sendall(struct.pack("!I", 5) + b"notjs")    # invalid JSON header
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as s:
            s.sendall(b"\x00\x00")                        # closes mid-prefix
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as s:
            s.sendall(struct.pack("!I", 0xFFFFFFFF))      # absurd header length
        header, data = request(self.port, {"type": REQUEST_CHUNK, "chunk_id": 3})
        self.assertEqual(data, b"three")

    def test_concurrent_requests(self):
        results, errors = [], []

        def worker():
            try:
                _, data = request(self.port, {"type": REQUEST_CHUNK, "chunk_id": 7})
                results.append(data)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(results, [b"seven" * 1000] * 20)

    def test_stop_closes_port(self):
        self.server.stop()
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", self.port), timeout=2)

    def test_peer_manifest_preferred_then_fallback(self):
        peer_path = os.path.join(self.tmp.name, "peer_manifest.json")
        with open(peer_path, "w") as f:
            json.dump({"file_name": "peer-specific", "chunks": []}, f)
        server = upload.start_upload_server(0, manifest_path=self.manifest_path,
                                            peer_manifest_path=peer_path, host="127.0.0.1")
        try:
            _, data = request(server.port, {"type": GET_MANIFEST})
            self.assertEqual(json.loads(data)["file_name"], "peer-specific")
            os.remove(peer_path)                              # falls back to the shared one
            _, data = request(server.port, {"type": GET_MANIFEST})
            self.assertEqual(json.loads(data), self.manifest)
            os.remove(self.manifest_path)                     # neither exists
            header, _ = request(server.port, {"type": GET_MANIFEST})
            self.assertEqual(header["type"], ERROR)
            self.assertEqual(header["reason"], "not_found")
        finally:
            server.stop()


if __name__ == "__main__":
    unittest.main()