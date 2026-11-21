
import socket
import time

from common.settings import (
    TRACKER_HOST,
    TRACKER_PORT,
    NUM_CHUNKS,
    PEER_TIMEOUT,
    HEARTBEAT_INTERVAL,
    REQUEST_TIMEOUT,
    ALLOW_PUBLIC_ADVERTISE,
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


# Number of successful and failed checks.
passed = 0
failed = 0


def check(description, condition):
    """Print the result of one test."""

    global passed, failed

    if condition:
        passed += 1
        print(f"PASS: {description}")
    else:
        failed += 1
        print(f"FAIL: {description}")


def request(message, expect_response=True):
    """Send one message to the tracker over a new TCP connection."""

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(REQUEST_TIMEOUT)
            sock.connect((TRACKER_HOST, TRACKER_PORT))

            send_message(sock, message)

            if expect_response:
                header, data = receive_message(sock)
                return header

            # Heartbeats are one-way messages.
            return None

    except (OSError, ConnectionError, ValueError) as error:
        print(f"Request failed: {error}")
        return None


def register(peer_id, port, is_seed, advertise_host=None):
    """Register a peer, optionally providing its reachable IP address."""

    message = {
        "type": REGISTER,
        "peer_id": peer_id,
        "port": port,
        "is_seed": is_seed,
    }

    if advertise_host is not None:
        message["advertise_host"] = advertise_host

    return request(message)


def heartbeat(peer_id, chunks_held):
    """Send a heartbeat without expecting a response."""

    request(
        {
            "type": HEARTBEAT,
            "peer_id": peer_id,
            "chunks_held": chunks_held,
        },
        expect_response=False,
    )


def get_peers(peer_id):
    """Ask the tracker for other active peers."""

    return request({
        "type": GET_PEERS,
        "peer_id": peer_id,
    })


def find_peer(peer_list, peer_id):
    """Find a peer by ID in a peer list."""

    return next(
        (peer for peer in peer_list if peer["peer_id"] == peer_id),
        None,
    )


def main():

    print("\n========== TRACKER TESTS ==========\n")

    # --------------------------------------------------
    # 1. Register a downloader.
    # --------------------------------------------------

    response = register("test_a", 9101, False)

    check(
        "downloader registration gets REGISTER_ACK",
        response is not None and response.get("type") == REGISTER_ACK,
    )

    # --------------------------------------------------
    # 2. Register a seeder.
    # --------------------------------------------------

    response = register("test_b", 9102, True)

    check(
        "seeder registration gets REGISTER_ACK",
        response is not None and response.get("type") == REGISTER_ACK,
    )

    # --------------------------------------------------
    # 3. Invalid registration.
    # --------------------------------------------------

    response = register("test_invalid", 0, False)

    check(
        "invalid port gets ERROR bad_request",
        response is not None
        and response.get("type") == ERROR
        and response.get("reason") == "bad_request",
    )

    # --------------------------------------------------
    # 4. Advertised IP address validation.
    # --------------------------------------------------

    # A valid private IP should be accepted.
    response = register(
        "test_advertised",
        9104,
        False,
        "192.168.1.50",
    )

    check(
        "valid advertised private IP gets REGISTER_ACK",
        response is not None and response.get("type") == REGISTER_ACK,
    )

    # An invalid IP string should be rejected.
    response = register(
        "test_bad_ip",
        9105,
        False,
        "not-an-ip",
    )

    check(
        "invalid advertised IP gets ERROR bad_request",
        response is not None
        and response.get("type") == ERROR
        and response.get("reason") == "bad_request",
    )

    # Public IP behavior depends on the configuration setting.
    response = register(
        "test_public_ip",
        9106,
        False,
        "8.8.8.8",
    )

    if ALLOW_PUBLIC_ADVERTISE:
        check(
            "public advertised IP is accepted when enabled",
            response is not None and response.get("type") == REGISTER_ACK,
        )
    else:
        check(
            "public advertised IP is rejected when disabled",
            response is not None
            and response.get("type") == ERROR
            and response.get("reason") == "bad_request",
        )

    # --------------------------------------------------
    # 5. Peer discovery.
    # --------------------------------------------------

    response = get_peers("test_a")

    check(
        "GET_PEERS returns PEER_LIST",
        response is not None and response.get("type") == PEER_LIST,
    )

    peer_list = response.get("peers", []) if response else []

    ids = [peer["peer_id"] for peer in peer_list]

    check(
        "peer list excludes the requester",
        "test_a" not in ids,
    )

    check(
        "peer list contains the other peer",
        "test_b" in ids,
    )

    # --------------------------------------------------
    # 6. Seeder information and host information.
    # --------------------------------------------------

    seeder = find_peer(peer_list, "test_b")

    check(
        "seeder reports all chunks",
        seeder is not None
        and seeder["chunks_held"] == NUM_CHUNKS,
    )

    check(
        "tracker records the peer host",
        seeder is not None
        and isinstance(seeder["host"], str)
        and bool(seeder["host"]),
    )

    # Verify that the tracker stored the advertised address.
    advertised_peer = find_peer(peer_list, "test_advertised")

    check(
        "tracker stores the advertised IP",
        advertised_peer is not None
        and advertised_peer["host"] == "192.168.1.50",
    )

    # --------------------------------------------------
    # 7. Heartbeat updates chunks_held.
    # --------------------------------------------------

    heartbeat("test_a", 10)

    deadline = time.time() + 2
    updated = False

    while time.time() < deadline:
        response = get_peers("test_b")

        if response is not None and response.get("type") == PEER_LIST:
            peer = find_peer(response["peers"], "test_a")

            if peer is not None and peer["chunks_held"] == 10:
                updated = True
                break

        time.sleep(0.1)

    check(
        "heartbeat updates chunks_held",
        updated,
    )

    # --------------------------------------------------
    # 8. Unknown peer.
    # --------------------------------------------------

    response = get_peers("unknown_peer")

    check(
        "unregistered peer gets ERROR unknown_peer",
        response is not None
        and response.get("type") == ERROR
        and response.get("reason") == "unknown_peer",
    )

    # --------------------------------------------------
    # 9. Register a peer that will become silent.
    # --------------------------------------------------

    response = register("test_silent", 9103, False)

    check(
        "silent peer registers successfully",
        response is not None and response.get("type") == REGISTER_ACK,
    )

    # --------------------------------------------------
    # 10. Keep test_a and test_b alive while test_silent
    #     stops sending heartbeats.
    # --------------------------------------------------

    print(
        f"\nWaiting approximately {PEER_TIMEOUT + 3} seconds "
        "for the silent peer to time out...\n"
    )

    end = time.time() + PEER_TIMEOUT + 3

    while time.time() < end:

        heartbeat("test_a", 10)
        heartbeat("test_b", NUM_CHUNKS)

        time.sleep(
            min(
                HEARTBEAT_INTERVAL,
                max(0, end - time.time()),
            )
        )

    # --------------------------------------------------
    # 11. Dead peer should be excluded from discovery.
    # --------------------------------------------------

    response = get_peers("test_a")

    ids = (
        [peer["peer_id"] for peer in response.get("peers", [])]
        if response is not None and response.get("type") == PEER_LIST
        else []
    )

    check(
        "silent peer was excluded from peer discovery",
        "test_silent" not in ids,
    )

    check(
        "active peer remains in peer discovery",
        "test_b" in ids,
    )

    # --------------------------------------------------
    # 12. A dead peer comes back alive when it sends
    #     a heartbeat.
    # --------------------------------------------------

    heartbeat("test_silent", 5)

    deadline = time.time() + 2
    revived = False

    while time.time() < deadline:

        response = get_peers("test_a")

        if response is not None and response.get("type") == PEER_LIST:

            peer = find_peer(response["peers"], "test_silent")

            if peer is not None and peer["chunks_held"] == 5:
                revived = True
                break

        time.sleep(0.1)

    check(
        "dead peer revives after a heartbeat",
        revived,
    )

    # --------------------------------------------------
    # Final summary.
    # --------------------------------------------------

    print("\n========== TEST SUMMARY ==========")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    if failed == 0:
        print("\nALL TESTS PASSED")
    else:
        print("\nSOME TESTS FAILED")


if __name__ == "__main__":
    main()
