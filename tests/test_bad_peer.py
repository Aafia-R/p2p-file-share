"""tests/test_bad_peer.py

N5: tests/bad_peer.py must be able to advertise a reachable address.
Uses the REAL tracker handlers (tracker.handle_client) behind a listener on
127.0.0.1 only.

    python -m unittest tests.test_bad_peer -v
"""

import os
import socket
import threading
import unittest
from unittest import mock

import tracker.tracker as tracker_mod
from tests import bad_peer


class TestBadPeerAdvertiseHost(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._print = getattr(tracker_mod, "print", None)
        tracker_mod.print = lambda *a, **k: None
        cls.registers = []                               # every REGISTER header the tracker saw
        cls._real_register = tracker_mod.handle_register

        def recording_register(conn, header):
            cls.registers.append(dict(header))
            return cls._real_register(conn, header)

        tracker_mod.handle_register = recording_register
        cls.server = socket.socket()
        cls.server.bind(("127.0.0.1", 0))
        cls.server.listen(16)
        cls.port = cls.server.getsockname()[1]

        def accept_loop():
            while True:
                try:
                    conn, addr = cls.server.accept()
                except OSError:
                    return
                threading.Thread(target=tracker_mod.handle_client, args=(conn, addr),
                                 daemon=True).start()

        threading.Thread(target=accept_loop, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.close()
        tracker_mod.handle_register = cls._real_register
        if cls._print is None:
            del tracker_mod.print
        else:
            tracker_mod.print = cls._print

    def setUp(self):
        with tracker_mod.peers_lock:
            tracker_mod.peers.clear()
        self.registers.clear()

    def register(self, advertise_host):
        """Run bad_peer's real registration against the loopback tracker."""
        with mock.patch.object(bad_peer, "TRACKER_HOST", "127.0.0.1"), \
             mock.patch.object(bad_peer, "TRACKER_PORT", self.port), \
             mock.patch.object(bad_peer, "ADVERTISE_HOST", advertise_host), \
             mock.patch("builtins.print"):
            bad_peer.register_with_tracker()

    # ----------------------------------------------------------- parsing
    def test_default_comes_from_peer_host(self):
        with mock.patch.dict(os.environ, {"PEER_HOST": " 192.168.1.50 "}):
            self.assertEqual(bad_peer.parse_args([]).advertise_host, "192.168.1.50")

    def test_option_overrides_peer_host(self):
        with mock.patch.dict(os.environ, {"PEER_HOST": "192.168.1.50"}):
            args = bad_peer.parse_args(["--advertise-host", "10.0.0.7"])
        self.assertEqual(args.advertise_host, "10.0.0.7")

    def test_unset_means_none(self):
        env = {k: v for k, v in os.environ.items() if k != "PEER_HOST"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertIsNone(bad_peer.parse_args([]).advertise_host)
        with mock.patch.dict(os.environ, {"PEER_HOST": "   "}):
            self.assertIsNone(bad_peer.parse_args([]).advertise_host)   # blank = unset

    def test_invalid_address_is_rejected(self):
        for bad in ("not-an-ip", "192.168.1", "999.1.1.1", "laptop1.local"):
            with mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                bad_peer.parse_args(["--advertise-host", bad])
            with mock.patch.dict(os.environ, {"PEER_HOST": bad}), \
                 mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                bad_peer.parse_args([])

    # ------------------------------------------------------ registration
    def test_configured_address_is_registered(self):
        self.register("192.168.1.50")
        self.assertEqual(self.registers[-1]["advertise_host"], "192.168.1.50")
        info = tracker_mod.peers[bad_peer.PEER_ID]
        self.assertEqual((info["host"], info["port"]), ("192.168.1.50", bad_peer.PEER_PORT))

    def test_unset_address_is_not_sent(self):
        self.register(None)
        self.assertNotIn("advertise_host", self.registers[-1])         # unchanged old behaviour
        self.assertEqual(tracker_mod.peers[bad_peer.PEER_ID]["host"], "127.0.0.1")  # source address

    def test_address_refused_by_tracker_gives_clear_error(self):
        # a valid IP, but public addresses are refused (ALLOW_PUBLIC_ADVERTISE = False)
        with self.assertRaisesRegex(RuntimeError, "8.8.8.8 was refused"):
            self.register("8.8.8.8")
        self.assertNotIn(bad_peer.PEER_ID, tracker_mod.peers)


if __name__ == "__main__":
    unittest.main()
