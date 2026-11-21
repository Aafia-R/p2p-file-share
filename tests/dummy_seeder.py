"""tests/dummy_seeder.py  (Part 2)

A small fake seeder so Part 2 can test download.py alone.
It speaks the agreed message contract in common/messages.py:

    GET_MANIFEST            -> MANIFEST + manifest.json bytes
    HAVE                    -> HAVE {chunks: [...]}
    REQUEST_CHUNK {chunk_id}-> CHUNK {chunk_id} + bytes   or ERROR not_found
    anything invalid        -> ERROR bad_request
One request and one reply per TCP connection, then the connection closes.

Chunks come from chunk_store: at start-up the seeder splits data/testfile.bin
into chunk files (chunk_store.import_file), the same way the real seeder will.

Run from anywhere (paths are relative to the repo root):
    python tests/dummy_seeder.py                         seeder on port 9101
    python tests/dummy_seeder.py --port 9102 --only 0-127
    python tests/dummy_seeder.py --port 9103 --die-after 40
    python tests/dummy_seeder.py --port 9104 --delay 4   (slower than the 3 s timeout)
By default it also registers with the tracker and sends heartbeats, like a real
peer. Use --no-tracker to skip that.

Needs data/testfile.bin and data/manifest.json (made by tools/make_manifest.py).
"""

import argparse
import os
import socket
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)  # so "common" and "peer" import from any working dir

from common import messages as M
from common.settings import (CHUNK_SIZE, FILE_NAME, HEARTBEAT_INTERVAL,
                             NUM_CHUNKS, PEER_PORTS, TRACKER_HOST, TRACKER_PORT)
from peer import chunk_store

serving = set()           # chunk ids this seeder is willing to serve
sent_count = 0            # chunks sent so far (for --die-after)
count_lock = threading.Lock()


def parse_args():
    p = argparse.ArgumentParser(description="Fake seeder for testing download.py")
    p.add_argument("--port", type=int, default=PEER_PORTS[0])
    p.add_argument("--id", help="peer id (default dummy<port>)")
    p.add_argument("--file", default=os.path.join(ROOT, "data", FILE_NAME))
    p.add_argument("--manifest", default=os.path.join(ROOT, "data", "manifest.json"))
    p.add_argument("--only", help="serve only chunks A-B, e.g. 0-127")
    p.add_argument("--delay", type=float, default=0.0,
                   help="seconds to wait before sending each chunk")
    p.add_argument("--die-after", type=int, default=0,
                   help="crash after sending this many chunks (simulates a failed peer)")
    p.add_argument("--no-tracker", action="store_true")
    p.add_argument("--tracker", default=f"{TRACKER_HOST}:{TRACKER_PORT}")
    return p.parse_args()


def error(conn, reason):
    M.send_message(conn, {"type": M.ERROR, "reason": reason})


def handle(conn, args):
    global sent_count
    try:
        conn.settimeout(10)
        header, _ = M.receive_message(conn)
        kind = header["type"]

        if kind == M.GET_MANIFEST:
            try:
                with open(args.manifest, "rb") as f:
                    M.send_message(conn, {"type": M.MANIFEST}, f.read())
            except FileNotFoundError:
                error(conn, "not_found")

        elif kind == M.HAVE:
            M.send_message(conn, {"type": M.HAVE, "chunks": sorted(serving)})

        elif kind == M.REQUEST_CHUNK:
            n = header.get("chunk_id")
            if isinstance(n, bool) or not isinstance(n, int) or not 0 <= n < NUM_CHUNKS:
                error(conn, "bad_request")
            elif n not in serving:
                error(conn, "not_found")
            else:
                data = chunk_store.get_chunk(n)
                if data is None:
                    error(conn, "not_found")
                else:
                    time.sleep(args.delay)
                    M.send_message(conn, {"type": M.CHUNK, "chunk_id": n}, data)
                    with count_lock:
                        sent_count += 1
                        total = sent_count
                    print(f"sent chunk {n} ({total} so far)")
                    if args.die_after and total >= args.die_after:
                        print(f"--die-after {args.die_after} reached: crashing now")
                        conn.close()
                        os._exit(1)   # abrupt death, no clean shutdown
        else:
            error(conn, "bad_request")

    except (ConnectionError, ValueError, socket.timeout, OSError) as e:
        print(f"connection problem: {e}")
    finally:
        conn.close()


def tracker_loop(args, peer_id):
    host, port = args.tracker.rsplit(":", 1)
    port = int(port)

    def send_once(header, wait_reply=False):
        with socket.create_connection((host, port), timeout=5) as s:
            M.send_message(s, header)
            return M.receive_message(s)[0] if wait_reply else None

    registered = False
    while True:
        try:
            if not registered:
                reply = send_once({"type": M.REGISTER, "peer_id": peer_id,
                                   "port": args.port, "is_seed": True}, True)
                registered = reply["type"] == M.REGISTER_ACK
                print(f"registered with tracker: {reply['type']}")
            else:
                send_once({"type": M.HEARTBEAT, "peer_id": peer_id,
                           "chunks_held": len(serving)})
        except (OSError, ValueError, ConnectionError) as e:
            print(f"tracker problem (will retry): {e}")
        time.sleep(HEARTBEAT_INTERVAL)


def main():
    args = parse_args()
    peer_id = args.id or f"dummy{args.port}"

    # own folder per seeder, so two dummy seeders never share chunk files
    chunk_store.set_folder(os.path.join(ROOT, "data", peer_id, "chunks"))
    total = chunk_store.import_file(args.file, CHUNK_SIZE)

    lo, hi = 0, NUM_CHUNKS - 1
    if args.only:
        lo, hi = (int(x) for x in args.only.split("-"))
    serving.update(n for n in chunk_store.list_chunks() if lo <= n <= hi)
    print(f"{peer_id}: imported {total} chunks, serving {len(serving)} "
          f"(ids {lo}-{hi}) on port {args.port}")

    if not args.no_tracker:
        threading.Thread(target=tracker_loop, args=(args, peer_id), daemon=True).start()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", args.port))
    server.listen(50)
    # On Windows, Ctrl+C is ignored while accept() blocks. A 1 second timeout
    # wakes the loop up regularly so Ctrl+C works.
    server.settimeout(1.0)
    try:
        while True:
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            conn.settimeout(None)  # the accepted socket inherits the timeout; handle() sets its own
            threading.Thread(target=handle, args=(conn, args), daemon=True).start()
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()