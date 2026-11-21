
# tests/dummy_peer.py
#
# Start the tracker first:
#   python -m tracker.tracker
#
# Then run this test:
#   python -m tests.dummy_peer
#
# Takes approximately 20 seconds because it tests peer timeout.

import socket
import time

from common.settings import (
    TRACKER_HOST,
    TRACKER_PORT,
    PEER_TIMEOUT,
    HEARTBEAT_INTERVAL,
    NUM_CHUNKS,
    REQUEST_TIMEOUT,
)

from common.messages import (
    REGISTER,
    REGISTER_ACK,
    HEARTBEAT,
    GET_PEERS,
    PEER_LIST,
    ERROR,
    send_message,
    receive_message,
)


# Counts how many tests fail.
failures = 0


def check(name, condition):
    """Print the result of one test and count failures."""

    global failures

    if condition:
        print(f"PASS: {name}")
    else:
        print(f"FAIL: {name}")
        failures += 1


def request(header, expect_reply=True):
    """Send one request over one TCP connection."""

    try:
        with socket.create_connection(
            (TRACKER_HOST, TRACKER_PORT),
            timeout=REQUEST_TIMEOUT
        ) as sock:

            send_message(sock, header)

            if expect_reply:
                reply, _ = receive_message(sock)
                return reply

        return None

    except (OSError, ConnectionError, ValueError) as error:
        print(f"[TEST] Request failed: {error}")
        return None


def register(peer_id, port, is_seed=False):
    """Register a peer with the tracker."""

    return request({
        "type": REGISTER,
        "peer_id": peer_id,
        "port": port,
        "is_seed": is_seed
    })


def heartbeat(peer_id, chunks_held):
    """Send a one-way heartbeat to the tracker."""

    request(
        {
            "type": HEARTBEAT,
            "peer_id": peer_id,
            "chunks_held": chunks_held
        },
        expect_reply=False
    )


def get_peers(peer_id):
    """Ask the tracker for all other registered peers."""

    return request({
        "type": GET_PEERS,
        "peer_id": peer_id
    })


def find_peer(peer_list, peer_id):
    """Find a peer by ID, or return None if it isn't present."""

    return next(
        (peer for peer in peer_list if peer.get("peer_id") == peer_id),
        None
    )


def main():

    # --------------------------------------------------------
    # 1. Test peer registration
    # --------------------------------------------------------

    r = register("test_a", 9101)

    check(
        "downloader registration gets REGISTER_ACK",
        r is not None and r.get("type") == REGISTER_ACK
    )

    r = register("test_b", 9102, is_seed=True)
    

    check(
        "seeder registration gets REGISTER_ACK",
        r is not None and r.get("type") == REGISTER_ACK
    )

    # Send an immediate heartbeat so the seeder stays alive
    # while the remaining setup tests are running.
    heartbeat("test_b", NUM_CHUNKS)

    # --------------------------------------------------------
    # 2. Test invalid registration
    # --------------------------------------------------------

    r = register("test_bad", 99999)

    check(
        "invalid port gets ERROR bad_request",
        r is not None
        and r.get("type") == ERROR
        and r.get("reason") == "bad_request"
    )

    # --------------------------------------------------------
    # 3. Test peer discovery
    # --------------------------------------------------------

    r = get_peers("test_a")

    valid_peer_list = (
        r is not None and r.get("type") == PEER_LIST
    )

    check("GET_PEERS returns PEER_LIST", valid_peer_list)

    if valid_peer_list:

        ids = [peer["peer_id"] for peer in r["peers"]]

        check(
            "peer list excludes the requester",
            "test_a" not in ids
        )

        check(
            "peer list contains the other peer",
            "test_b" in ids
        )

        seed = find_peer(r["peers"], "test_b")

        check(
            "seeder reports all chunks",
            seed is not None
            and seed["chunks_held"] == NUM_CHUNKS
        )

        check(
            "tracker records the peer host",
            seed is not None and bool(seed["host"])
        )

    # --------------------------------------------------------
    # 4. Test heartbeat updates
    # --------------------------------------------------------

    heartbeat("test_a", 10)

    # Poll until the tracker reports the updated chunk count.
    # This avoids relying on an arbitrary fixed sleep.

    deadline = time.time() + 2
    updated = False

    while time.time() < deadline:

        r = get_peers("test_b")

        if r is not None and r.get("type") == PEER_LIST:

            peer_a = find_peer(r["peers"], "test_a")

            if peer_a is not None and peer_a["chunks_held"] == 10:
                updated = True
                break

        time.sleep(0.1)

    check("heartbeat updates chunks_held", updated)

    # --------------------------------------------------------
    # 5. Test unknown peer
    # --------------------------------------------------------

    r = get_peers("ghost")

    check(
        "unregistered peer gets ERROR unknown_peer",
        r is not None
        and r.get("type") == ERROR
        and r.get("reason") == "unknown_peer"
    )

    # --------------------------------------------------------
    # 6. Test inactive peer removal
    # --------------------------------------------------------

    r = register("test_silent", 9103)

    check(
        "silent peer registers successfully",
        r is not None and r.get("type") == REGISTER_ACK
    )

    print(
        f"\nWaiting approximately {PEER_TIMEOUT + 3} seconds "
        "for the silent peer to time out...\n"
    )

    # Keep test_a and test_b alive while test_silent
    # deliberately stops sending heartbeats.

    end = time.time() + PEER_TIMEOUT + 3

    while time.time() < end:

        heartbeat("test_a", 10)
        heartbeat("test_b", NUM_CHUNKS)

        time.sleep(
            min(HEARTBEAT_INTERVAL, max(0, end - time.time()))
        )

    r = get_peers("test_a")

    valid_peer_list = (
        r is not None and r.get("type") == PEER_LIST
    )

    if valid_peer_list:

        ids = [peer["peer_id"] for peer in r["peers"]]

        check(
            "silent peer was removed",
            "test_silent" not in ids
        )

        check(
            "active peer remains registered",
            "test_b" in ids
        )

    else:
        check("final peer list is available", False)

    # --------------------------------------------------------
    # Final result
    # --------------------------------------------------------

    print("\n" + "=" * 40)

    if failures == 0:
        print("ALL TESTS PASSED")
    else:
        print(f"{failures} TEST(S) FAILED")

    print("=" * 40)


if __name__ == "__main__":
    main()
