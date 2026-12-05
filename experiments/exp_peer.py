"""experiments/exp_peer.py

Runs ONE peer process for the experiment scripts (started by experiments/lab.py,
not by hand). It is the real peer (peer.peer.Peer) or the real bad peer
(tests/bad_peer.py), with one addition: an optional UPLOAD RATE LIMIT.

Why a rate limit: on one laptop the peers talk over 127.0.0.1, which is far
faster than a real network, so a 64 MiB download would finish almost at once
and the experiments would only measure CPU and disk speed. With
--upload-rate R, each peer sends at most R MiB/s in total (chunks are sent one
at a time, each after CHUNK_SIZE / R seconds), like a home connection with a
limited uplink. Downloads, HAVE and manifest replies are not limited.

    python experiments/exp_peer.py --id s1 --port 19711 --tracker-port 19700 \
        --data-dir <dir> --log-dir <dir> [--seed] [--upload-rate 4] [--bad-rate 0.2]

--bad-rate runs tests/bad_peer.py instead (corrupts that fraction of chunks,
random seed 42). It reads the shared data/ folder of the repository and finds
the tracker through the TRACKER_HOST / TRACKER_PORT environment variables,
which lab.py sets.
"""

import argparse
import os
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from common.settings import CHUNK_SIZE  # noqa: E402

MIB = 1024 * 1024


class Uplink:
    """Lets one chunk 'through' at a time, each taking CHUNK_SIZE / rate seconds."""

    def __init__(self, mib_per_second):
        self.seconds_per_chunk = CHUNK_SIZE / (mib_per_second * MIB)
        self.lock = threading.Lock()

    def wait_for_slot(self):
        with self.lock:
            time.sleep(self.seconds_per_chunk)


def parse_args():
    ap = argparse.ArgumentParser(description="One peer for the experiment scripts")
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--tracker-port", type=int, required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--log-dir", required=True)
    ap.add_argument("--seed", action="store_true", help="start as a seeder")
    ap.add_argument("--upload-rate", type=float, default=0,
                    help="upload limit in MiB/s (0 = unlimited)")
    ap.add_argument("--bad-rate", type=float, default=None,
                    help="run tests/bad_peer.py, corrupting this fraction of chunks")
    return ap.parse_args()


def run_bad_peer(args, uplink):
    from tests import bad_peer

    if uplink is not None:
        real_get_chunk = bad_peer.get_chunk

        def limited_get_chunk(chunk_id):
            uplink.wait_for_slot()
            return real_get_chunk(chunk_id)

        bad_peer.get_chunk = limited_get_chunk

    sys.argv = ["bad_peer", "--id", args.id, "--port", str(args.port),
                "--corrupt-rate", str(args.bad_rate), "--seed", "42"]
    bad_peer.main()
    return 0


def run_peer(args, uplink):
    from peer import peer as peer_mod, upload

    if uplink is not None:
        real_serve = upload.UploadServer._handle_request_chunk

        def limited_serve(self, conn, who, header):
            uplink.wait_for_slot()
            return real_serve(self, conn, who, header)

        upload.UploadServer._handle_request_chunk = limited_serve

    p = peer_mod.Peer(args.id, args.port, seed=args.seed,
                      tracker_address=("127.0.0.1", args.tracker_port),
                      data_dir=args.data_dir, log_dir=args.log_dir)
    return p.run()


def main():
    args = parse_args()
    uplink = Uplink(args.upload_rate) if args.upload_rate > 0 else None
    if args.bad_rate is not None:
        return run_bad_peer(args, uplink)
    return run_peer(args, uplink)


if __name__ == "__main__":
    sys.exit(main())
