# Design and Configuration

## Shared Configuration

All common configuration values are maintained in:

`common/settings.py`

This prevents different project components from using inconsistent values.

### Network Configuration

| Setting | Value | Purpose |
|---|---|---|
| TRACKER_HOST | `127.0.0.1` by default | Tracker address used by peers |
| TRACKER_PORT | 9000 | Tracker listening port |
| PEER_PORTS | 9101, 9102 | Peer ports on each laptop |

`TRACKER_HOST` can be overridden through an environment variable:

```python
TRACKER_HOST = os.environ.get("TRACKER_HOST", "127.0.0.1")
TRACKER_PORT = int(os.environ.get("TRACKER_PORT", 9000))
```

The tracker server binds to `0.0.0.0` so it can accept connections through its available IPv4 network interfaces. Peers must connect using the tracker's actual reachable IP address, not `0.0.0.0`.

`127.0.0.1` refers to the current machine or network namespace. When using multiple laptops or Docker containers, the tracker address must be configured appropriately. The default is `127.0.0.1` rather than `localhost` because on Windows `localhost` tries IPv6 first, which can add about a second to every connection.

### File and Chunk Configuration

| Setting | Value | Purpose |
|---|---:|---|
| FILE_NAME | `testfile.bin` | Test file name |
| FILE_SIZE | 64 MiB | Original file size |
| CHUNK_SIZE | 256 KiB | Size of each chunk |
| NUM_CHUNKS | 256 | Total number of chunks |
| HASH_ALGO | sha256 | Integrity verification |

The file is divided into 256 chunks:

```python
NUM_CHUNKS = FILE_SIZE // CHUNK_SIZE
```

Each chunk receives its own SHA-256 hash. The complete file also has an overall SHA-256 hash.

### Swarm Configuration

| Setting | Value |
|---|---:|
| NUM_PEERS | 5 |
| Seeder count | 1 |
| Downloader count | 4 |

### Timing Configuration

| Setting | Value | Purpose |
|---|---:|---|
| HEARTBEAT_INTERVAL | 5 seconds | Peer heartbeat frequency |
| MISSED_HEARTBEATS | 3 | Missed heartbeat intervals before removal |
| PEER_TIMEOUT | 15 seconds | Peer removal timeout |
| REQUEST_TIMEOUT | 3 seconds | Socket/request timeout |
| HAVE_REFRESH_INTERVAL | 2 seconds | Chunk availability refresh |
| MAX_PENDING_PER_PEER | 2 | Maximum waiting requests per peer |

A peer is considered inactive after its heartbeat timeout expires.

### Transfer Configuration

| Setting | Value | Purpose |
|---|---:|---|
| BUFFER_SIZE | 64 KiB | Maximum bytes requested in one socket read |
| MAX_RETRIES | 3 | Total attempts per chunk |

`BUFFER_SIZE` is not the chunk size. A 256 KiB chunk can require multiple socket reads.

`MAX_RETRIES = 3` means three attempts in total, including the initial attempt. Timeouts and hash-verification failures both count as failed attempts.

A failed chunk is retried from another peer when possible. A chunk that has used all its attempts is not fatal: it gets a new round later (see below).

### Download Recovery and Chunk Ordering

| Setting (in `peer/download.py`) | Value | Purpose |
|---|---:|---|
| NO_PROGRESS_TIMEOUT | 120 seconds | A download fails after this long without verified chunk progress |
| CHUNK_READ_TIMEOUT | 10 seconds | Longest pause allowed between socket reads while a chunk is received. Connecting still uses `REQUEST_TIMEOUT` (3 s), as do `HAVE` and tracker requests |
| DISCOVERY_TIMEOUT (in `peer/peer.py`) | None | A downloader started before any seeder waits until a peer with chunks appears, instead of giving up. It logs `WAITING_FOR_PEERS` every 10 s |

- The timer resets **only** when the number of verified, saved chunks increases.
- Tracker polls, `HAVE` messages, peer discovery or revival, and failed requests do **not** reset it.
- A download therefore fails 120 seconds after its last verified chunk if no further chunk arrives.
- In experiment S2, keep a seeder outage **below about 100 seconds**. A returning peer needs a few seconds (tracker poll plus revival cooldown) before chunks flow again.
- The timeout is a code constant, not a Docker environment variable or command-line option. Changing it means editing `peer/download.py` and rebuilding the Docker image on every laptop.

Chunks are requested in a random order that is **deterministic per peer ID**. Each downloader shuffles its chunk list once, seeded with its peer ID, so different downloaders hold different chunks early on and can serve each other. Repeated runs with the same peer IDs reuse the same chunk orders. Network and thread timing can still vary between runs.

### Network Experiment Configuration

| Setting | Values |
|---|---|
| NETEM_DELAY_MS | 50 ms, 100 ms |
| NETEM_LOSS_PERCENT | 1%, 5% |

These values are experiment configurations. Network conditions are applied separately through network emulation scripts.


## Tracker

The tracker maintains a record of active peers.

Each peer registers with the tracker and periodically sends heartbeats.

The heartbeat includes the number of chunks currently held by that peer.

The tracker:

- Accepts peer registration.
- Obtains peer IP addresses from their TCP connections.
- Returns the available peer list.
- Excludes the requesting peer from its own peer list.
- Receives heartbeat updates.
- Tracks peer activity and chunk counts.
- Removes peers after the heartbeat timeout expires.

The tracker uses a thread-safe peer registry because multiple peer connections can be handled concurrently.

The current tracker implementation accepts connections on `0.0.0.0` and uses a separate background cleanup thread.

The tracker also serves a `/status` JSON endpoint on port 9001, which the web dashboard (`dashboard/index.html`) reads once per second.

The dashboard shows each peer's role, chunk count and alive or dead status live, and can replay a finished run from the peers' CSV logs. See [Dashboard](dashboard.md).

### Tracker Services

| Service | Port | Purpose |
|---|---:|---|
| TCP Tracker | 9000 | Peer registration, discovery, heartbeats |
| HTTP Status API | 9001 | Tracker status monitoring |

### Peer Lifecycle

Each registered peer maintains an `alive` status.

- **Registration:** New peers register with their peer ID, host, port, seeder status, and available chunk count.
- **Heartbeat:** Peers periodically send heartbeat messages to update their activity and chunk information.
- **Timeout Detection:** Peers that fail to send heartbeats within 15 seconds are marked as dead.
- **Dead Peer Retention:** Dead peer records remain in the tracker for 60 seconds before cleanup.
- **Peer Revival:** A previously inactive peer can become alive again by sending a valid heartbeat.
- **Peer Discovery:** The `GET_PEERS` operation excludes inactive peers from discovery results.

### HTTP Status Monitoring

The tracker provides an HTTP `/status` endpoint on port `9001`.

It returns information about registered peers, including:

- `peer_id`
- `host`
- `port`
- `is_seed`
- `chunks_held`
- `alive`

CORS support is enabled for HTTP status monitoring.

### Tracker Internal Implementation

The tracker implementation in `tracker/tracker.py` includes the following functions:

| Function | Responsibility |
|---|---|
| `handle_register()` | Validates registration details, records the peer's IP address and port, and sends `REGISTER_ACK`. |
| `handle_heartbeat()` | Validates heartbeat information and updates the peer's chunk count and last-seen timestamp. |
| `handle_get_peers()` | Validates the requester and returns the available peer list. |
| `cleanup_peers()` | Identifies and removes peers that have exceeded the timeout period. |
| `cleanup_loop()` | Runs periodic peer cleanup in the background. |
| `handle_client()` | Receives and processes one client request per TCP connection, then closes the connection. |
| `start_tracker()` | Creates the TCP server, listens for connections, and starts a separate thread for each client. |

The tracker uses:
- `threading.Lock()` to protect the shared peer registry.
- `threading.Thread()` to handle concurrent client connections.
- A daemon background thread for periodic peer cleanup.
- Socket timeouts to prevent client connections from waiting indefinitely.
- `SO_REUSEADDR` to allow the server to reuse its port after restarting.

## Peer Process

`peer/peer.py` runs one peer. Startup order:

1. Prepare the peer's own storage folder, `data/<peer_id>/chunks`.
2. A **seeder** imports `data/testfile.bin` and verifies every chunk against `data/manifest.json` before it registers, so it never advertises chunks it does not have.
3. Start the CSV logger.
4. A **downloader** that restarts re-checks the chunks saved last time against its saved manifest and deletes bad ones.
5. Start the upload server, then `REGISTER` with the tracker.

Then three loops run in the background:

| Loop | What it does |
|---|---|
| Heartbeat | Sent at once, again whenever the chunk count changes, otherwise every 5 s. Downloaders skip peers the tracker lists with 0 chunks, so this is how fast a downloader becomes a source. |
| Tracker check | Every 12 s `GET_PEERS`; if the tracker forgot the peer (for example after a tracker restart), it registers again. |
| Download | Waits until a peer with chunks exists, fetches and validates the manifest, then downloads. Afterwards the peer keeps seeding. |

Ctrl+C or a Docker stop shuts the peer down gracefully. Chunks on disk are never deleted.

## Download Engine

`peer/download.py` and `peer/scheduler.py`.

- **Two workers per source peer** (`MAX_PENDING_PER_PEER`), so a source has at most two requests waiting. Each worker keeps one reused connection for its chunk requests (see [Connection Behaviour](protocol.md#connection-behaviour)).
- **Chunk order:** each downloader requests chunks in its own fixed random order, seeded by its peer ID. Downloaders therefore hold different chunks early on and serve each other instead of all asking the seeder for the same chunks.
- **Scheduling:** a chunk is handed to one worker at a time. Failures are counted per real peer, so a peer's second worker never counts as "another source".
- **Verification:** every chunk's size and SHA-256 are checked before it is saved; at the end the whole file's SHA-256 is checked.
- **Retries:** a chunk gets 3 attempts per round (timeouts and hash mismatches count; `not_found` from an outdated `HAVE` list does not), preferably from a peer that has not failed it. A chunk that used its attempts gets a new round as soon as a new holder appears, or after 10 s.
- **Peer failures:** a peer is dropped after 3 failures in a row while another source is available. The only remaining source gets up to 10 failures, with pauses doubling from 0.5 s to 4 s, so a slow link is not mistaken for a dead peer. A dropped peer is revived when the tracker lists it again (at most every 5 s).
- **Giving up:** only after 120 s without a new verified chunk. Verified chunks are kept, so a later run resumes.

## Upload Server

`peer/upload.py` answers `GET_MANIFEST`, `HAVE` and `REQUEST_CHUNK`, with one thread per connection. A connection may carry several requests, one after another. It is closed when the client closes it, after 10 s without a request, after a malformed message, or when the peer stops.

## Storage and Logging

- `peer/chunk_store.py` keeps one file per chunk (`chunk_<n>.bin`). It writes to a temporary file and renames it, so a crash never leaves a half-written chunk.
- `peer/logger.py` writes every event to `logs/<peer_id>.csv` (`timestamp, peer_id, event_type, details`), for example `DOWNLOAD_START`, `CHUNK_RECEIVED`, `CHUNK_FAILED`, `PEER_DROPPED` and `DOWNLOAD_COMPLETE`. The experiments and the dashboard's Replay view read these logs.
