
# tests/test_messages.py

import json
import socket
import struct
import threading
import unittest

from common.messages import (
    send_message,
    receive_message,
    MAX_DATA_SIZE,
    CHUNK,
    HEARTBEAT,
)


class TestMessages(unittest.TestCase):

    def setUp(self):
        """Create connected sockets before each test."""
        self.sender, self.receiver = socket.socketpair()

    def tearDown(self):
        """Close sockets after each test."""
        self.sender.close()
        self.receiver.close()

    # --------------------------------------------------------
    # Test 1: Binary payload roundtrip
    # --------------------------------------------------------

    def test_binary_payload_roundtrip(self):

        original_data = b"A" * (256 * 1024)

        header = {
            "type": CHUNK,
            "chunk_id": 0,
        }

        thread = threading.Thread(
            target=send_message,
            args=(self.sender, header, original_data),
        )

        thread.start()

        received_header, received_data = receive_message(self.receiver)

        thread.join()

        self.assertEqual(received_header["type"], CHUNK)
        self.assertEqual(received_header["chunk_id"], 0)
        self.assertEqual(received_header["data_length"], len(original_data))
        self.assertEqual(received_data, original_data)

    # --------------------------------------------------------
    # Test 2: Message without payload
    # --------------------------------------------------------

    def test_message_without_payload(self):

        header = {
            "type": HEARTBEAT,
            "peer_id": "peer1",
        }

        send_message(self.sender, header)

        received_header, received_data = receive_message(self.receiver)

        self.assertEqual(received_header["type"], HEARTBEAT)
        self.assertEqual(received_header["peer_id"], "peer1")
        self.assertEqual(received_header["data_length"], 0)
        self.assertEqual(received_data, b"")

    # --------------------------------------------------------
    # Test 3: Connection closes before complete message
    # --------------------------------------------------------

    def test_incomplete_message_raises_connection_error(self):

        self.sender.sendall(b"\x00\x00")
        self.sender.close()

        with self.assertRaises(ConnectionError):
            receive_message(self.receiver)

    # --------------------------------------------------------
    # Test 4: Oversized payload received is rejected
    # --------------------------------------------------------

    def test_oversized_payload_is_rejected(self):

        header = {
            "type": CHUNK,
            "data_length": MAX_DATA_SIZE + 1,
        }

        header_bytes = json.dumps(header).encode("utf-8")

        frame = struct.pack("!I", len(header_bytes)) + header_bytes

        self.sender.sendall(frame)

        with self.assertRaises(ValueError):
            receive_message(self.receiver)

    # --------------------------------------------------------
    # Test 5: Missing message type received is rejected
    # --------------------------------------------------------

    def test_missing_message_type_is_rejected(self):

        header = {
            "data_length": 0,
        }

        header_bytes = json.dumps(header).encode("utf-8")

        frame = struct.pack("!I", len(header_bytes)) + header_bytes

        self.sender.sendall(frame)

        with self.assertRaises(ValueError):
            receive_message(self.receiver)

    # --------------------------------------------------------
    # Test 6: Fragmented TCP reads
    # --------------------------------------------------------

    def test_fragmented_tcp_reads(self):

        header = {
            "type": "TEST",
            "data_length": 5,
        }

        payload = b"Hello"

        header_bytes = json.dumps(header).encode("utf-8")

        frame = struct.pack("!I", len(header_bytes)) + header_bytes + payload

        def send_fragments():
            for byte in frame:
                self.sender.sendall(bytes([byte]))

        thread = threading.Thread(target=send_fragments)

        thread.start()

        received_header, received_data = receive_message(self.receiver)

        thread.join()

        self.assertEqual(received_header["type"], "TEST")
        self.assertEqual(received_data, payload)

    # --------------------------------------------------------
    # Test 7: Sending header without type is rejected
    # --------------------------------------------------------

    def test_send_without_type_is_rejected(self):

        with self.assertRaises(ValueError):
            send_message(self.sender, {"peer_id": "p1"})

    # --------------------------------------------------------
    # Test 8: Sending oversized payload is rejected
    # --------------------------------------------------------

    def test_send_oversized_payload_is_rejected(self):

        with self.assertRaises(ValueError):
            send_message(
                self.sender,
                {"type": CHUNK},
                b"x" * (MAX_DATA_SIZE + 1),
            )

    # --------------------------------------------------------
    # Test 9: Sending non-dictionary header is rejected
    # --------------------------------------------------------

    def test_send_non_dict_header_is_rejected(self):

        with self.assertRaises(TypeError):
            send_message(self.sender, "CHUNK")

    # --------------------------------------------------------
    # Test 10: Invalid JSON header is rejected
    # --------------------------------------------------------

    def test_invalid_json_header_is_rejected(self):

        bad = b"{not json"

        frame = struct.pack("!I", len(bad)) + bad

        self.sender.sendall(frame)

        with self.assertRaises(ValueError):
            receive_message(self.receiver)

    # --------------------------------------------------------
    # Test 11: Zero header length is rejected
    # --------------------------------------------------------

    def test_zero_header_length_is_rejected(self):

        self.sender.sendall(struct.pack("!I", 0))

        with self.assertRaises(ValueError):
            receive_message(self.receiver)


if __name__ == "__main__":
    unittest.main()
