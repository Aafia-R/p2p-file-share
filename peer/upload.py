# peer/upload.py
# Upload server: answers GET_MANIFEST, HAVE and REQUEST_CHUNK from other peers.
#
# Connections are REUSED: a downloader may send several requests one after
# another on the same TCP connection. For each connection the server loops:
# read one message, send its reply, read the next message. Each request gets
# exactly one reply (a normal reply or an ERROR). The connection is closed
# when:
#   - the client closes it (also the old style: one request, then close),
#   - nothing arrives for IO_TIMEOUT seconds (idle connection),
#   - a frame is malformed (we answer ERROR bad_request, then close, because
#     the byte stream may be out of sync),
#   - sending a reply fails,
#   - the server is stopping.
# Requests with a valid frame but bad content (unknown type, bad chunk_id)
# get ERROR bad_request and the connection stays open.
#
# Usage (from peer.py):
#   from peer import upload
#   server = upload.start_upload_server(port)     # listens on 0.0.0.0:<port>
#   ...
#   server.stop()                                 # in the shutdown routine

import os
import socket
import threading
import time
from common.messages import (
    CHUNK,
    ERROR,
    GET_MANIFEST,
    HAVE,
    MANIFEST,
    REQUEST_CHUNK,
    receive_message,
    send_message,
)
from common.settings import NUM_CHUNKS
from peer import chunk_store, logger

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_MANIFEST_PATH = os.path.join(PROJECT_ROOT, "data", "manifest.json")

# Per-connection socket timeout. Used both as the I/O timeout while a message
# is being received/sent and as the idle limit between two requests on a
# reused connection. Longer than the downloader's REQUEST_TIMEOUT so a slow
# link doesn't cut off a transfer, but short enough that a dead or forgotten
# connection can't hold a thread forever.
IO_TIMEOUT = 10


class UploadServer:
    def __init__(self, port, manifest_path=DEFAULT_MANIFEST_PATH, host="0.0.0.0",
                 peer_manifest_path=None):
        self.host = host
        self.port = port  # replaced by the real port if 0 was given
        self.manifest_path = manifest_path  # shared fallback (seeder's manifest)
        self.peer_manifest_path = peer_manifest_path  # this peer's own copy, served first
        self._sock = None
        self._thread = None
        self._stop = threading.Event()
        self._conns = set()
        self._conns_lock = threading.Lock()

    # ------------------------------------------------------------ lifecycle
    def start(self):
        """Bind and start accepting in a background thread.
        Raises OSError if the port is unavailable."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # On Windows SO_REUSEADDR lets two processes bind the same port,
        # which hides "port already in use" errors, so only set it elsewhere.
        if os.name != "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((self.host, self.port))
            sock.listen(64)
        except OSError:
            sock.close()
            raise
        sock.settimeout(0.5)          # so the accept loop can notice stop()
        self._sock = sock
        self.port = sock.getsockname()[1]

        self._thread = threading.Thread(
            target=self._accept_loop, name="upload-accept", daemon=True
        )
        self._thread.start()
        logger.log_event("UPLOAD_SERVER_STARTED", {"host": self.host, "port": self.port})

    def stop(self):
        """Stop accepting, close the listening socket and every open connection
        (including idle reused connections)."""
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        with self._conns_lock:
            conns = list(self._conns)
        for conn in conns:
            # shutdown() first: on Linux, close() alone does not wake a thread
            # that is blocked in recv() on the same socket. shutdown() makes
            # that recv() return at once, so the handler thread ends promptly
            # and the client sees the connection close.
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2)
        logger.log_event("UPLOAD_SERVER_STOPPED", {"port": self.port})

    # ------------------------------------------------------------ internals
    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break                 # listening socket was closed by stop()
            threading.Thread(
                target=self._handle_connection,
                args=(conn, addr),
                name="upload-conn",
                daemon=True,
            ).start()

    def _handle_connection(self, conn, addr):
        """Serve requests on one connection until it ends (see top comment)."""
        who = f"{addr[0]}:{addr[1]}"
        with self._conns_lock:
            self._conns.add(conn)
        try:
            conn.settimeout(IO_TIMEOUT)
            first = True              # True until the first message has arrived
            while not self._stop.is_set():
                try:
                    header, _ = receive_message(conn)
                except ValueError as e:           # malformed frame / header
                    # The stream may be out of sync, so answer and close.
                    self._send_error(conn, "bad_request")
                    logger.log_event("UPLOAD_BAD_REQUEST", {"from": who, "error": str(e)})
                    return
                except OSError as e:
                    # Client closed (ConnectionError) or idle timeout: normal
                    # end of a reused connection, so no log. Also quiet while
                    # the server is stopping. A failure on the FIRST message
                    # is still logged, as before.
                    quiet = self._stop.is_set() or (
                        not first and isinstance(e, (ConnectionError, socket.timeout))
                    )
                    if not quiet:
                        logger.log_event("UPLOAD_RECEIVE_FAILED",
                                         {"from": who, "error": str(e)})
                    return
                first = False

                msg_type = header["type"]
                if msg_type == GET_MANIFEST:
                    ok = self._handle_get_manifest(conn, who)
                elif msg_type == HAVE:
                    ok = self._handle_have(conn, who)
                elif msg_type == REQUEST_CHUNK:
                    ok = self._handle_request_chunk(conn, who, header)
                else:
                    ok = self._send_error(conn, "bad_request")
                    logger.log_event("UPLOAD_BAD_REQUEST", {"from": who, "type": str(msg_type)})

                if ok is False:       # reply could not be sent: connection is broken
                    return
        except Exception as e:                    # never let one connection kill the server
            logger.log_event("UPLOAD_INTERNAL_ERROR", {"from": who, "error": repr(e)})
        finally:
            with self._conns_lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    def _read_manifest(self):
        """Peer-specific manifest first, shared one as fallback. None if neither exists."""
        for path in (self.peer_manifest_path, self.manifest_path):
            if not path:
                continue
            for _ in range(3):
                try:
                    with open(path, "rb") as f:
                        return f.read()
                except FileNotFoundError:
                    break  # try the next path
                except PermissionError:
                    time.sleep(0.05)  # Windows: file briefly locked during a replace
                except OSError:
                    break
        return None

    # Each _handle_* method answers ONE request and returns True if the reply
    # was sent, False if sending failed (the caller then closes the connection).

    def _handle_get_manifest(self, conn, who):
        manifest_bytes = self._read_manifest()
        if manifest_bytes is None:
            ok = self._send_error(conn, "not_found")
            logger.log_event("UPLOAD_MANIFEST_MISSING", {
                "from": who,
                "paths": [p for p in (self.peer_manifest_path, self.manifest_path) if p]})
            return ok
        try:
            send_message(conn, {"type": MANIFEST}, manifest_bytes)
        except (OSError, ValueError) as e:
            logger.log_event("MANIFEST_SEND_FAILED", {"to": who, "error": str(e)})
            return False
        logger.log_event("MANIFEST_SENT", {"to": who, "bytes": len(manifest_bytes)})
        return True

    def _handle_have(self, conn, who):
        # Polled by every downloader every ~2 s, so this is deliberately not logged.
        try:
            send_message(conn, {"type": HAVE, "chunks": chunk_store.list_chunks()})
        except (OSError, ValueError):
            return False
        return True

    def _handle_request_chunk(self, conn, who, header):
        chunk_id = header.get("chunk_id")
        if (
            isinstance(chunk_id, bool)
            or not isinstance(chunk_id, int)
            or not 0 <= chunk_id < NUM_CHUNKS
        ):
            ok = self._send_error(conn, "bad_request")
            logger.log_event("UPLOAD_BAD_REQUEST", {"from": who, "chunk_id": str(chunk_id)})
            return ok

        data = chunk_store.get_chunk(chunk_id)
        if data is None:
            ok = self._send_error(conn, "not_found")
            logger.log_event("CHUNK_NOT_FOUND", {"chunk": chunk_id, "to": who})
            return ok

        try:
            send_message(conn, {"type": CHUNK, "chunk_id": chunk_id}, data)
        except (OSError, ValueError) as e:
            logger.log_event("CHUNK_SEND_FAILED", {"chunk": chunk_id, "to": who, "error": str(e)})
            return False
        logger.log_event("CHUNK_SENT", {"chunk": chunk_id, "to": who, "bytes": len(data)})
        return True

    @staticmethod
    def _send_error(conn, reason):
        """Send ERROR {reason}. Returns True if it was sent, False if not."""
        try:
            send_message(conn, {"type": ERROR, "reason": reason})
        except (OSError, ValueError):
            return False
        return True


def start_upload_server(port, manifest_path=DEFAULT_MANIFEST_PATH, host="0.0.0.0",
                        peer_manifest_path=None):
    """Create and start an UploadServer. Returns it; call .stop() to shut down."""
    server = UploadServer(port, manifest_path=manifest_path, host=host,
                          peer_manifest_path=peer_manifest_path)
    server.start()
    return server