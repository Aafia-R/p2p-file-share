"""tests/swarm_peer.py

Runs ONE real peer (peer.peer.Peer) for tests/test_swarm.py, with its own
data and log folders and a loopback tracker:

    python tests/swarm_peer.py <peer_id> <port> <seed 0|1> <data_dir> <log_dir> <tracker_port>

Environment (tests only):
    SWARM_UPLOAD_DELAY  seconds to wait before serving each chunk. Makes a
                        loopback swarm behave like a slower LAN, so there is
                        time for downloaders to exchange chunks.
"""

import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from peer import peer as peer_mod, upload

peer_id, port, seed = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "1"
data_dir, log_dir, tracker_port = sys.argv[4], sys.argv[5], int(sys.argv[6])

delay = float(os.environ.get("SWARM_UPLOAD_DELAY", "0") or 0)
if delay > 0:
    serve_chunk = upload.UploadServer._handle_request_chunk

    def slow_serve_chunk(self, conn, who, header):
        time.sleep(delay)
        return serve_chunk(self, conn, who, header)

    upload.UploadServer._handle_request_chunk = slow_serve_chunk

p = peer_mod.Peer(peer_id, port, seed=seed, tracker_address=("127.0.0.1", tracker_port),
                  data_dir=data_dir, log_dir=log_dir)
sys.exit(p.run())
