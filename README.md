# Peer-to-Peer File Sharing System

A Python-based peer-to-peer file sharing system developed as a Computer Networks course project.

The system uses a central tracker for peer discovery while peers exchange file chunks directly with one another. Files are divided into chunks, verified using SHA-256 hashes, and downloaded from multiple peers.

## 1. Project Overview

The project demonstrates important networking concepts:

- TCP client-server communication
- Peer registration and discovery
- Heartbeat-based peer monitoring
- Chunk-based file transfer
- Parallel downloading from multiple peers
- SHA-256 integrity verification
- Handling peer failures
- Network delay and packet-loss experiments
- Monitoring transfer progress through a web dashboard

### System Architecture

The system contains:

1. **Tracker:** Maintains information about active peers and helps peers discover one another.
2. **Seeder:** Initially possesses the complete file and makes its chunks available.
3. **Downloaders:** Obtain chunks from available peers and reconstruct the original file.
4. **Dashboard:** Shows the peers live (role, chunks held, alive or dead) and replays finished runs from the peers' logs (see [Network Monitoring Dashboard](#network-monitoring-dashboard)).

The tracker coordinates peer discovery, but file data is transferred directly between peers.

### Prerequisites

- Python 3.9 or newer (the Docker image uses Python 3.11). Only the standard library is used: there is nothing to install with `pip`.
- Docker Desktop, only for the multi-laptop deployment (see [Docker Deployment](#docker-deployment-multi-laptop-setup)).
- Windows PowerShell for the Docker start scripts.

### Quick Start (one machine)

Run every command from the repository root, each long-running one in its own terminal:

```powershell
python -m tools.make_test_file
python -m tools.make_manifest
```

```powershell
python -m tracker.tracker
```

```powershell
python -m peer.peer --id peer1 --port 9101 --seed
```

```powershell
python -m peer.peer --id peer2 --port 9102
```

Peer 2 downloads the file into `data/peer2/testfile.bin`, then keeps running as a source for others. Add more downloaders with other IDs and ports. Watch progress on the dashboard (`dashboard/index.html`) or in `logs/peer2.csv`, and stop each process with `Ctrl+C`. Check the result with:

```powershell
python -m tools.verify_file data/peer2/testfile.bin
```

Starting `peer2` again resumes from the chunks it already has. Add `--fresh` to start the download from zero.

## 2. Project Structure

```text
p2p-file-share/
│
├── README.md
├── config.txt
├── .gitignore
│
├── common/
│   ├── settings.py
│   └── messages.py
│
├── tools/
│   ├── make_test_file.py
│   ├── make_manifest.py
│   └── verify_file.py
│
├── tracker/
│   └── tracker.py
│
├── dashboard/
│   ├── index.html
│   ├── app.js
│   └── styles.css
│
├── peer/
│   ├── peer.py
│   ├── upload.py
│   ├── logger.py
│   ├── chunk_store.py
│   ├── scheduler.py
│   └── download.py
│
├── tests/
│   ├── test_messages.py          # unit tests (python -m unittest ...)
│   ├── test_logger.py
│   ├── test_upload.py
│   ├── test_peer.py
│   ├── test_bad_peer.py
│   ├── test_dummy_downloader.py
│   ├── test_docker_scripts.py    # runs test_start_common.ps1 (Windows only)
│   ├── test_start_common.ps1
│   ├── test_swarm.py             # whole system: real tracker + 4 peers
│   ├── test_download.py          # script: python tests/test_download.py
│   ├── dummy_peer.py             # tracker integration test (needs a running tracker)
│   ├── dummy_seeder.py           # test helpers
│   ├── dummy_downloader.py
│   ├── bad_peer.py               # sends corrupted chunks (S4)
│   └── swarm_peer.py
│
├── docker/
│   ├── Dockerfile
│   ├── start_common.ps1          # shared functions for the start scripts
│   ├── start_laptop1.ps1
│   ├── start_laptop2.ps1
│   ├── start_laptop3.ps1
│   └── stop_all.ps1
│
├── experiments/
│   ├── run_s1_parallel.py
│   ├── run_s2_failure.py
│   ├── run_s3_netem.py
│   ├── run_s4_corrupt.py
│   ├── netem_on.sh
│   ├── netem_off.sh
│   ├── make_graphs.py
│   └── results/
│
├── report/
│   ├── section_part1.md
│   ├── section_part2.md
│   └── section_part3.md
│
├── slides/
│
├── data/
├── logs/
└── captures/
```

The `data/`, `logs/`, and `captures/` directories contain generated or runtime files and are not committed to Git.

Empty directories that need to be tracked should contain a `.gitkeep` file.

## 3. Shared Project Configuration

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

The downloader should try another peer when possible. If all attempts fail, the chunk should return to the pending queue rather than immediately terminating the entire download.

### Download Recovery and Chunk Ordering

| Setting (in `peer/download.py`) | Value | Purpose |
|---|---:|---|
| NO_PROGRESS_TIMEOUT | 120 seconds | A download fails after this long without verified chunk progress |
| CHUNK_READ_TIMEOUT | 10 seconds | Longest pause allowed between socket reads while a chunk is received. Connecting still uses `REQUEST_TIMEOUT` (3 s), as do `HAVE` and tracker requests |
| DISCOVERY_TIMEOUT (in `peer/peer.py`) | None | A downloader started before any seeder waits until a peer with chunks appears, instead of giving up. It logs `WAITING_FOR_PEERS` every 10 s |

- The timer resets **only** when the number of verified, saved chunks increases.
- Tracker polls, `HAVE` messages, peer discovery or revival, and failed requests do **not** reset it.
- A download therefore fails 120 seconds after its last verified chunk if no further chunk arrives.
- For S2, keep the planned seeder outage **below about 100 seconds**. A returning peer needs a few seconds (tracker poll plus revival cooldown) before chunks flow again.
- The timeout is a code constant, not a Docker environment variable or command-line option. Changing it means editing `peer/download.py` and rebuilding the Docker image on every laptop.

Chunks are requested in a random order that is **deterministic per peer ID**. Each downloader shuffles its chunk list once, seeded with its peer ID, so different downloaders hold different chunks early on and can serve each other. Repeated runs with the same peer IDs reuse the same chunk orders. Network and thread timing can still vary between runs.

### Network Experiment Configuration

| Setting | Values |
|---|---|
| NETEM_DELAY_MS | 50 ms, 100 ms |
| NETEM_LOSS_PERCENT | 1%, 5% |

These values are experiment configurations. Network conditions are applied separately through network emulation scripts.

## 4. Communication Protocol

All components use the shared communication functions in:

`common/messages.py`

```python
send_message(sock, header, data=b"")

receive_message(sock)
```

`send_message()` sends a complete framed message.

`receive_message()` receives one complete message and returns:

```python
(header, data)
```

### Message Framing

Each message consists of:

1. A 4-byte unsigned integer containing the JSON header length.
2. A UTF-8 JSON header.
3. An optional binary payload.

The 4-byte prefix uses network byte order (big-endian).

The JSON header contains a `data_length` field specifying the size of the binary payload.

The sender calculates and adds `data_length` automatically.

Control messages normally have an empty payload (`b""`).

### Message Size Limits

| Limit | Value |
|---|---:|
| Maximum JSON header | 1 MiB |
| Maximum binary payload | 1 MiB |
| Maximum normal chunk | 256 KiB |

The maximum payload is four times the configured chunk size:

```python
MAX_DATA_SIZE = 4 * CHUNK_SIZE
```

This allows a limited payload size while keeping normal chunk transfers within the limit.

### Message Types

#### Peer ↔ Tracker

| Message | Purpose |
|---|---|
| REGISTER | Peer registers with tracker |
| REGISTER_ACK | Tracker acknowledges registration |
| HEARTBEAT | Peer reports that it is alive |
| GET_PEERS | Peer requests the peer list |
| PEER_LIST | Tracker returns the peer list |

#### Peer ↔ Peer

| Message | Purpose |
|---|---|
| HAVE | Downloader asks which chunks a peer has; peer replies with chunk IDs |
| GET_MANIFEST | Peer requests the file manifest |
| MANIFEST | Peer returns the manifest |
| REQUEST_CHUNK | Peer requests a particular chunk |
| CHUNK | Peer sends the requested chunk |

#### General

| Message | Purpose |
|---|---|
| ERROR | Communicates an error condition |

### Agreed Message Contract

The following definitions are the shared protocol contract. All three project parts must implement these exact fields and behaviours.

#### Peer ↔ Tracker

**1. REGISTER**

Request:

```json
{
  "type": "REGISTER",
  "peer_id": "peer_1",
  "port": 9101,
  "is_seed": true
}
```

Response:

```json
{
  "type": "REGISTER_ACK"
}
```

Fields:

- `peer_id`: Unique identifier of the peer.
- `port`: Port on which the peer accepts incoming connections.
- `is_seed`: Whether the peer initially possesses the complete file.

The peer does not send its own host address. The tracker obtains the connecting peer's IP address directly from the TCP connection:

```python
host = conn.getpeername()[0]
```

**2. HEARTBEAT**

Request:

```json
{
  "type": "HEARTBEAT",
  "peer_id": "peer_1",
  "chunks_held": 10
}
```

This is a one-way message. The tracker does not send a response.

`chunks_held` represents the number of chunks currently held by the peer, not a list of chunk IDs.

**3. GET_PEERS**

Request:

```json
{
  "type": "GET_PEERS",
  "peer_id": "peer_1"
}
```

Response:

```json
{
  "type": "PEER_LIST",
  "peers": [
    {
      "peer_id": "peer_2",
      "host": "192.168.1.20",
      "port": 9102,
      "chunks_held": 256
    }
  ]
}
```

The tracker returns registered peers except the requesting peer.

The peer records contain:

- `peer_id`
- `host`
- `port`
- `chunks_held`

A peer that is not registered receives an `ERROR` response with reason `unknown_peer`.

#### Peer ↔ Peer

**4. GET_MANIFEST**

Request:

```json
{
  "type": "GET_MANIFEST"
}
```

No additional header fields are required.

**5. MANIFEST**

Response header:

```json
{
  "type": "MANIFEST"
}
```

The actual manifest is serialized as JSON and sent in the binary `data` payload, not as a `manifest` header field.

**6. HAVE**

Request:

```json
{
  "type": "HAVE"
}
```

The request contains no additional header fields.

Response:

```json
{
  "type": "HAVE",
  "chunks": [0, 1, 5, 8]
}
```

The `chunks` field contains the IDs of chunks currently held by that peer.

The downloader polls each peer every 2 seconds using this request. There are no unsolicited chunk-availability announcements.

**7. REQUEST_CHUNK**

Request:

```json
{
  "type": "REQUEST_CHUNK",
  "chunk_id": 5
}
```

Only `chunk_id` is required. There is no `request_id` field in this protocol.

**8. CHUNK**

Response header:

```json
{
  "type": "CHUNK",
  "chunk_id": 5
}
```

The requested chunk bytes are sent in the binary `data` payload.

The CHUNK response does not contain a hash. The downloader verifies the received bytes using the expected hash from the manifest.

If the requested chunk is unavailable, the peer responds with an `ERROR` message using reason `not_found`.

#### General Error Message

**9. ERROR**

Example:

```json
{
  "type": "ERROR",
  "reason": "bad_request"
}
```

Standardized error reasons:

| Reason | Meaning |
|---|---|
| `not_found` | Requested chunk or manifest is not held |
| `bad_request` | Required fields are missing or invalid |
| `unknown_peer` | Tracker does not know the supplied peer ID |

`unknown_peer` applies to `GET_PEERS`, not `HEARTBEAT`, because HEARTBEAT does not receive a response.

Any request that expects a response may receive an `ERROR` instead of its normal response.

### Connection Behaviour

Tracker messages (REGISTER, GET_PEERS, HEARTBEAT) still use one TCP connection per request: each connection carries one request and, where defined, one response, then closes. HEARTBEAT is one-way and closes after the message is processed.

Peer-to-peer connections may carry several requests, one after another, each answered before the next is sent. A request is never sent before the previous reply has been fully received, so there is at most one request waiting per connection.

The downloader keeps one connection per worker thread and sends that worker's REQUEST_CHUNK requests over it one after another. Each worker has its own connection, so a peer that is served by two workers sees two connections. This avoids a new TCP handshake and a new TCP slow start for every chunk, which was expensive under network delay.

HAVE and GET_MANIFEST are small and rare. The downloader still sends each of them on its own connection.

The server closes a peer-to-peer connection that has been idle for 10 seconds. Some peers (old-style peers such as `tests/bad_peer.py`) close the connection after every reply. Before reusing a connection, the downloader therefore checks it without waiting:

- **Closed on purpose** by the peer (a normal TCP close, FIN): the downloader opens a new connection. Nothing was sent yet, so this is not a failure.
- **Reset** (RST): on Windows, a peer process that crashes resets its connections. This counts as a failure at once, so a dead peer is detected without first spending a reconnect attempt on it (a refused connection takes about 2 seconds on Windows).
- If the peer closes the connection on purpose just as a request is sent (a race with the idle timeout), the request is repeated once on a new connection. This is not counted as a failure.

The downloader closes its connection after a timeout, a connection error, a malformed message or an unexpected reply, because a late reply could otherwise arrive and put the stream out of sync. It keeps the connection after an ERROR not_found reply or a chunk whose hash does not match, because the reply was well-formed.

### TCP Receiving Behaviour

TCP does not guarantee that one `recv()` call returns an entire message.

The internal `_receive_exact()` helper repeatedly reads data until the requested number of bytes has arrived.

If the connection closes before the complete message arrives, it raises `ConnectionError`.

### Validation and Error Handling

The communication module validates:

- Header must be a dictionary.
- Every message must contain a non-empty string `type`.
- Header must be valid JSON.
- Payload length must be a non-negative integer.
- Payload must not exceed the maximum allowed size.
- Header must not exceed the maximum allowed size.

The sender also validates that the payload is bytes-like.

The original header dictionary is copied before adding `data_length`, so the caller's dictionary is not modified.

The message framing module validates general message structure. Individual handlers are responsible for validating message-specific fields.

### Error Handling Contract for Teammates

Peer communication can fail in different ways:

| Exception | Meaning | Required handling |
|---|---|---|
| ConnectionError | Connection closed before a complete message arrived | Mark peer failed and retry |
| socket.timeout | Socket operation exceeded its timeout | Mark peer failed and retry |
| ValueError | Invalid or malformed message | Reject message and treat peer as failed |

`socket.timeout` is different from `ConnectionError`. Download and upload components must catch both exceptions where appropriate.

A malformed message should not crash the overall peer process. It should be rejected and handled as a peer communication failure.

## 5. Part Responsibilities

### Part 1: Tracker and Shared Infrastructure

- Shared configuration in `common/settings.py`.
- Shared message protocol in `common/messages.py`.
- Test file generation.
- Manifest generation and SHA-256 hashing.
- File verification.
- Tracker implementation.
- Peer registration and heartbeat monitoring.
- Peer discovery.
- `/status` JSON endpoint.
- Web dashboard.
- Docker setup.
- S1 parallel source experiment.
- S4 corrupted chunk experiment.
- Part 1 report section.

### Part 2: Downloading

- Chunk storage.
- Chunk scheduling.
- Download manager.
- Multiple-source downloading.
- Retry and peer-failure handling.
- Recovery from interrupted downloads.
- Part 2 report section.

Shared interface contract:

```python
chunk_store.has_chunk(n)

chunk_store.get_chunk(n)

chunk_store.save_chunk(n, data)

chunk_store.list_chunks()


download.start_download(manifest, tracker_address)
```

### Part 3: Uploading and Integration

- Peer upload handling.
- Main peer process.
- Event logging.
- Integration of downloading and uploading.
- Docker setup for the third laptop.
- Network emulation.
- Performance graphs.
- Final integration and testing.
- Part 3 report section.

Shared logging contract:

```python
logger.log_event(type, details)
```

## 6. Tracker Behaviour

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

The dashboard shows each peer's role, chunk count and alive or dead status live, and can replay a finished run from the peers' CSV logs. See [Network Monitoring Dashboard](#network-monitoring-dashboard).

## 7. Experiments

### Before Running S1–S4

- Keep all participating laptops plugged into power.
- Set Windows **Sleep** to **Never** for the duration of the experiments.
- The display does not need to stay on; it can turn off independently.

Modern Standby can pause or throttle peer processes. That distorts timing measurements and can trigger the 120-second no-progress timeout (`NO_PROGRESS_TIMEOUT`).

### How the Experiment Scripts Work

Each experiment has a script in `experiments/`. A script starts the real tracker code and real peer processes on one laptop (all on `127.0.0.1`, ports 19700 and up, so they never clash with a running swarm). It runs every configuration `--repeats` times (default 5), and saves the results:

```text
experiments/results/<experiment>/<date-time>/
    config.json    settings, arguments, Python version, git commit
    runs.csv       one row per run: download time, throughput, failures, ...
    summary.csv    mean, standard deviation, min and max per configuration
    logs/<run>/    every peer's CSV log and console output, plus the tracker log
```

Configurations are interleaved (1, 2, 3, 4, 1, 2, 3, 4, ...) so a slow moment on the laptop does not affect only one of them.

**Upload limit.** Over `127.0.0.1` a 64 MiB file would arrive almost instantly, so the numbers would only reflect CPU and disk speed. Each peer's upload is therefore limited to `--upload-rate` MiB/s (default 4). This is done in `experiments/exp_peer.py`, which runs the normal peer with a wrapper that sends one chunk at a time, each after `CHUNK_SIZE / rate` seconds, like a connection with a limited uplink. The peer code itself is unchanged.

All numbers come from the peers' own CSV logs (`DOWNLOAD_START`, `CHUNK_RECEIVED`, `CHUNK_FAILED`, `DOWNLOAD_COMPLETE`, ...). The download time is the transfer time that `download.py` records in `DOWNLOAD_COMPLETE`.

Generate the test data first (see [Quick Start](#quick-start-one-machine)), then run from the repository root:

| Experiment | Command | Time (5 repeats) |
|---|---|---:|
| S1 Parallel downloading | `python -m experiments.run_s1_parallel` | about 4 min |
| S2 Peer failure | `python -m experiments.run_s2_failure` | about 5 min |
| S3 Network conditions | `python -m experiments.run_s3_netem` (needs Docker Desktop) | about 15 min |
| S4 Corrupted chunks | `python -m experiments.run_s4_corrupt` | about 4 min |
| Graphs | `python -m experiments.make_graphs` (needs `matplotlib`) | seconds |

Every script has `--help`. Common options: `--repeats N`, `--upload-rate MiB/s`, `--timeout s`.

Peers are named as in the real deployment: seeders `peer1`, `peer2`, …, then the downloader (for example `peer3` after two seeders), and `bad_peer` for the corrupting peer in S4.

### S1: Parallel Downloading

k seeders (`peer1` … `peerk`, k = 1, 2, 3 and 4, `--sources`) and one downloader, the next peer number (`peer2` … `peer5`). The **baseline is 1 source**, an ordinary client-server download. With k sources the ideal is k times faster. `summary.csv` reports the speedup and the efficiency (speedup / k).

### S2: Peer Failure

One downloader, three scenarios (`--scenarios`):

| Scenario | What happens | Measured |
|---|---|---|
| `baseline` | 2 seeders, nothing fails | reference time |
| `crash` | 2 seeders; at half the file (`--kill-at 0.5`) seeder `peer2` is killed (hard stop, like a crash) | extra time, time until the downloader drops `peer2` (`detect_s`) |
| `outage` | 1 seeder only; at half the file it is killed, stays down for `--outage` seconds (default 20), then restarts on the same port | stall (`stall_s`) and time from restart to the next chunk (`recovery_s`) |

Keep `--outage` well below 100 s: a download gives up after 120 s without a new chunk (see [Download Recovery and Chunk Ordering](#download-recovery-and-chunk-ordering)).

### S3: Network Conditions

Two seeders and one downloader under each condition: `baseline`, `delay50`, `delay100` (netem delay in ms), `loss1`, `loss5` (packet loss in %). The values come from `NETEM_DELAY_MS` and `NETEM_LOSS_PERCENT` in `common/settings.py`.

Network emulation (`tc netem`) only exists on Linux. On Windows the script therefore starts one Docker container from the `p2p-file-share` image (build it first, see [Build the Docker Image](#build-the-docker-image)) with the `NET_ADMIN` capability, mounts the repository and runs the experiment inside. `experiments/netem_on.sh` and `netem_off.sh` add and remove the condition on the container's loopback device. Results appear in `experiments/results/` on the host as usual.

On loopback, netem acts on both directions: a 50 ms delay adds about 100 ms to the round-trip time, and loss applies to packets in both directions. Inside the container the loopback MTU is set to 1500 bytes, as on Ethernet.

On a Linux machine, run it directly as root: `sudo python3 -m experiments.run_s3_netem --inside`. The netem scripts can also be used by hand there: `sudo sh experiments/netem_on.sh 100 0 eth0`.

### S4: Corrupted Chunk Handling

One downloader, one good seeder and a second source:

- `baseline`: a second **good** seeder.
- `bad20`, `bad50`: `tests/bad_peer.py` corrupting 20% or 50% of its chunks (`--rates`).

The bad peer picks its corrupted chunks with random seed 42, so the script knows exactly which chunks are bad. It checks that every rejected chunk was really corrupted (`rejected_all_really_corrupt`), that none was accepted (`bad_chunks_accepted` must be 0), and that the final file hash is correct.

`--bad-only` adds one run per rate with the bad peer as the **only** source. The download must then end with `DOWNLOAD_FAILED` after 120 s instead of accepting bad data or retrying forever. Each of these runs takes over 2 minutes.

### Graphs

```powershell
python -m experiments.make_graphs
```

This draws the newest results of every experiment into PNG files next to its `summary.csv`: download time per configuration (with the ideal line for S1), a timeline of chunks received for the S2 scenarios, and detected corrupted chunks for S4. It needs `matplotlib` (`python -m pip install matplotlib`), the only package outside the standard library. The experiments themselves do not need it.

### Results From the Real 3-Laptop Swarm

The scripts above run on one laptop. To include results from the real Docker swarm, run the scenario by hand (for example stop the seeder with `docker stop p2p-peer1` during a download, then `docker start p2p-peer1`). Afterwards copy every laptop's `logs\` folder into one folder, for example `experiments\results\real\run1\laptop2\`, and summarise all downloads in it:

```powershell
python -m experiments.lab analyze experiments\results\real\run1
```

This writes `real_runs.csv` in that folder, with the same metrics as the local runs. Each laptop's clock is used only for that laptop's own durations.

## 8. Testing and Integration

### Full Test Suite

Most tests need `data/testfile.bin` and `data/manifest.json`, so generate them first (see [Quick Start](#quick-start-one-machine)). Then, from the repository root:

```powershell
python -m unittest discover -s tests -p "test_*.py"
```

This takes about two minutes. It also runs `tests/test_download.py`, which can be run on its own:

```powershell
python tests/test_download.py
```

Run one test module, or one test, with:

```powershell
python -m unittest tests.test_peer -v
python -m unittest tests.test_peer.<ClassName>.<test_name>
```

`peer/scheduler.py` and `peer/chunk_store.py` also contain self-tests: `python -m peer.scheduler`, `python -m peer.chunk_store`.

### Message Tests

Tests in `tests/test_messages.py` cover:

1. Successful 256 KiB binary payload round trip.
2. Successful control message without a payload.
3. `ConnectionError` when the connection closes before a complete message arrives.
4. Rejection of an oversized `data_length`.
5. Rejection of a message header missing `type`.
6. Correct reconstruction of messages delivered through fragmented send operations.
7. Rejection of a header without a message type when sending.
8. Rejection of an oversized outgoing payload.
9. Rejection of a non-dictionary outgoing header.
10. Rejection of invalid JSON headers.
11. Rejection of a zero-length header.

Run the message tests from the repository root:

```powershell
python -m unittest tests.test_messages -v
```

### Tracker Integration Test

`tests/dummy_peer.py` tests tracker behaviour using real TCP connections.

It checks:

- Successful downloader registration.
- Successful seeder registration.
- Invalid registration handling.
- Peer list response.
- Exclusion of the requesting peer.
- Seeder chunk count.
- Tracker-obtained host address.
- Heartbeat chunk-count updates.
- Unknown peer handling.
- Removal of inactive peers.
- Continued presence of active peers.

Start the tracker in one terminal:

```powershell
python -m tracker.tracker
```

Run the dummy peer test in another terminal:

```powershell
python -m tests.dummy_peer
```

### Integration Checkpoints

The complete system should demonstrate:

- Seeder and downloader reconstruct a file with the correct SHA-256 hash.
- Fresh repository clone builds and runs successfully.
- One seeder and four downloaders can participate in the swarm.
- Downloading can occur from multiple sources.
- A peer can stop during a download without preventing completion.
- Docker setup works across laptops.
- Network experiments produce usable logs and results.

## 9. Git Workflow

The project uses separate branches for individual parts.

Current branches:

- `main`
- `part1-tracker`
- `part2-download`
- `part3-upload`
- `integration`: all three parts merged together, plus integration fixes

Work should be committed to the appropriate feature branch, not directly to `main`.

### Update Your Branch

```powershell
git fetch origin
git switch part1-tracker
git pull
```

Replace `part1-tracker` with your own branch when necessary.

### Commit Your Changes

```powershell
git add .
git commit -m "Describe your changes"
git push
```

### Integrate Part 1 Into Another Part

For a teammate working on Part 2:

```powershell
git fetch origin
git switch part2-download
git merge origin/part1-tracker
```

For Part 3:

```powershell
git fetch origin
git switch part3-upload
git merge origin/part1-tracker
```

Shared interfaces and configuration should be integrated early enough that teammates can implement against the same contracts.

Each member should work on their own branch, review another part's code, and coordinate before integration.

## 10. File Generation and Verification Tools

The project includes three Python utilities for generating test files, creating chunk manifests, and verifying file integrity.

### 10.1 Test File Generator

File: `tools/make_test_file.py`

Generates a deterministic 64 MiB binary test file.

- Output: `data/testfile.bin`
- File size: 64 MiB (67,108,864 bytes).
- Generates data in 1 MiB blocks to avoid loading the entire file into memory.
- Uses a fixed random seed (`42`) for repeatability within the same Python version.

Run from the repository root:

```powershell
python -m tools.make_test_file
```

### 10.2 Manifest Generator

File: `tools/make_manifest.py`

Reads the generated test file and creates a JSON manifest containing:

- Original filename and file size.
- Chunk size and total number of chunks.
- Hashing algorithm (SHA-256).
- Individual SHA-256 hash for each chunk.
- Overall SHA-256 hash of the complete file.

Project configuration:

| Setting | Value |
|---|---:|
| File size | 64 MiB |
| Chunk size | 256 KiB |
| Number of chunks | 256 |
| Hash algorithm | SHA-256 |

Output: `data/manifest.json`

Run:

```powershell
python -m tools.make_manifest
```

### 10.3 File Verification Tool

File: `tools/verify_file.py`

Verifies a file against the hashes stored in a manifest.

It checks:

1. Whether the file exists.
2. Whether its size matches the manifest.
3. Whether every chunk has the expected SHA-256 hash.
4. Whether the overall file hash matches.

The tool collects corrupted chunk indexes instead of stopping at the first corrupted chunk.

Run:

```powershell
python -m tools.verify_file <file> [manifest.json]
```

Example:

```powershell
python -m tools.verify_file data/testfile.bin
```

The manifest defaults to `data/manifest.json` if no second argument is provided.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | Verification successful |
| 1 | Verification failed |
| 2 | Verification could not run: usage error, missing file or manifest, or invalid manifest |

### Testing Results

The following normal-case checks have been completed successfully:

- Generated the 64 MiB test file.
- Generated a manifest containing 256 chunk hashes.
- Verified all 256 chunks against the original file.
- Confirmed that the overall file hash matches.

Reference file hash for the generated test file:

```text
45581d305941fbabc46eac1027f88e99fdc8dfd3de474343dc93a61766d2fd61
```

### Execution Convention

Project Python modules should be executed from the repository root using module execution (`python -m`) to ensure imports from `common` resolve correctly.

## 11. .gitignore

Generated files and runtime data should not be committed.

The project's `.gitignore` includes:

```gitignore
# Python
__pycache__/
*.py[cod]

# Local runtime data (only the top-level folders: the logs saved
# inside experiments/results/ are evidence and ARE committed)
/data/
/logs/
/captures/

# Virtual environments
.venv/
venv/

# IDE
.vscode/
.idea/
```

## 12. Project Goals

The final system should demonstrate:

- Reliable peer discovery.
- Direct peer-to-peer data transfer.
- Parallel downloading from multiple sources.
- Chunk integrity verification.
- Recovery from peer failures.
- Performance evaluation under different network conditions.
- Monitoring through a live dashboard.
- Reproducible experiments and measurable results.

The final project should allow another person to clone the repository, configure the environment, start the tracker and peers, reproduce the file transfer, and verify the downloaded file's integrity.


---

## Tracker Implementation

The tracker is responsible for maintaining the list of active peers in the P2P network and helping peers discover one another.

### Implemented Features

- **Peer registration (`REGISTER`):** Peers register with their peer ID, listening port, and seeder status. The tracker obtains the peer's IP address from the TCP connection.
- **Registration acknowledgement (`REGISTER_ACK`):** Confirms successful registration.
- **Heartbeat handling (`HEARTBEAT`):** Peers periodically report how many chunks they currently hold. The tracker updates their last-seen timestamp and chunk count.
- **Peer discovery (`GET_PEERS`):** Returns the registered peers, excluding the requesting peer.
- **Peer timeout cleanup:** A background thread checks for inactive peers every second. Peers are removed after 15 seconds without a heartbeat.
- **Error handling:** Invalid registration requests receive `ERROR bad_request`. Requests from unregistered peers receive `ERROR unknown_peer` where applicable.
- **Concurrent connections:** Each accepted client connection is handled in a separate thread.
- **Thread safety:** A lock protects the shared peer registry from concurrent modifications.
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

### Configuration

| Setting | Value |
|---|---:|
| Tracker port | 9000 |
| Heartbeat interval | 5 seconds |
| Missed heartbeat threshold | 3 |
| Peer timeout | 15 seconds |
| Cleanup interval | 1 second |

The tracker listens on `0.0.0.0`, allowing connections through available network interfaces. The default local tracker host for clients is `127.0.0.1`. For multi-machine testing, peers must configure `TRACKER_HOST` with the tracker's LAN IP address.

### Running the Tracker

Start the tracker from the project root:

```powershell
python -m tracker.tracker
```

The tracker listens on port 9000. Press `Ctrl+C` to shut it down.

### Tracker Testing

The integration test in `tests/dummy_peer.py` checks:

1. Downloader and seeder registration.
2. Invalid port rejection.
3. Peer discovery and requester exclusion.
4. Seeder chunk count and peer IP recording.
5. Heartbeat updates to `chunks_held`.
6. Rejection of requests from unknown peers.
7. Removal of inactive peers after timeout.
8. Preservation of active peers that continue sending heartbeats.

Run the test with:

```powershell
python -m tests.dummy_peer
```

**Result:** All tracker integration tests passed.

## Test Results

### Message Protocol Tests

Run:

```powershell
python -m unittest tests.test_messages -v
```

**Result:** 11 tests passed.

The tests cover binary payload transmission, empty payloads, fragmented TCP reads, incomplete connections, malformed JSON, invalid headers, and oversized payload handling.

### Tracker Integration Tests

Run:

```powershell
python -m tests.dummy_peer
```

**Result:** All tests passed, including peer registration, discovery, heartbeat handling, and inactive peer removal.

---

## Tracker Peer Lifecycle Management

### Overview
The tracker manages peer registration, peer discovery, heartbeat monitoring, and inactive peer cleanup. It uses TCP for peer communication and HTTP for status monitoring.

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

### Testing

Extended the tracker integration tests in `tests/dummy_peer.py` to verify:

- Successful peer registration.
- Peer discovery and self-exclusion.
- Seeder chunk availability.
- Heartbeat-based chunk count updates.
- Rejection of unknown peers.
- Removal of inactive peers from discovery.
- Continued discovery of active peers.
- Revival of previously inactive peers after a heartbeat.

**Result:** All reported integration test checks passed, including heartbeat timeout detection and peer revival.

---

### Bad Peer (Corruption Testing)

`tests/bad_peer.py` simulates a malicious or faulty peer that deliberately sends corrupted file chunks. It is used to test whether downloaders can detect corrupted data through SHA-256 verification and recover by requesting chunks from another peer.

**Features:**
- Registers with the tracker as a seeder (`is_seed=True`).
- Advertises all 256 chunks through the `HAVE` response.
- Serves the original test file and manifest.
- Randomly selects a subset of chunks to corrupt.
- Uses a fixed random seed (`42` by default), making corruption reproducible.
- Flips one bit in the first byte of each selected chunk.
- Supports configurable peer ID, port, corruption rate, and random seed.
- Can advertise a reachable LAN IP to the tracker (`--advertise-host`, default: the `PEER_HOST` environment variable), like `peer.py`.

**Run:**

Start the tracker first, then run:

```powershell
python -m tests.bad_peer
```

To customize corruption:

```powershell
python -m tests.bad_peer --corrupt-rate 0.2 --seed 42
```

**Multi-laptop (S4) setup:** run the bad peer on **Laptop 1**, directly on the host (not in Docker). It reads `data\testfile.bin` and `data\manifest.json`, which only Laptop 1 has. It must advertise Laptop 1's LAN IP. Otherwise the tracker records the connection's source address, which, with the tracker in Docker, is not reachable from the other laptops. From the project root:

```powershell
$env:TRACKER_HOST = "LAPTOP1_IP"
$env:PEER_HOST    = "LAPTOP1_IP"     # or: --advertise-host LAPTOP1_IP
python -m tests.bad_peer --port 9103 --corrupt-rate 0.2 --seed 42
```

Allow inbound TCP port **9103** through Laptop 1's firewall (see the port table under Docker Deployment). Check `http://LAPTOP1_IP:9001/status`: `bad_peer` must be listed with host `LAPTOP1_IP` and port `9103`. If `PEER_HOST` is not a valid IP address, the bad peer stops with an error. If the tracker refuses the address (for example a public IP), registration fails with a hint.

The bad peer does not re-register after a tracker restart. Restart it if the tracker was restarted.

**Default configuration:**
- Peer ID: `bad_peer`
- Port: `9103`
- Advertised IP: `PEER_HOST`, or not sent if unset
- Corruption rate: `20%`
- Random seed: `42`
- Expected corrupted chunks: `51 out of 256`

**Expected behaviour:**

The bad peer tests downloader integrity verification and retry behaviour:
1. **With a good seeder available:** every corrupted chunk fails SHA-256 verification (`CHUNK_FAILED` with reason `hash_mismatch`), is rejected, and is fetched again, preferably from a peer that has not failed it. The download completes with the correct whole-file hash.
2. **With only the bad peer available:** the always-corrupted chunks never verify. Each such chunk gets `MAX_RETRIES` (3) attempts per round and a new round every `GIVE_UP_COOLDOWN` (10 s), so there is no tight retry loop. The download fails with reason `no new chunk for 120 s` once `NO_PROGRESS_TIMEOUT` passes without a verified chunk. Every clean chunk is still downloaded and kept.

The bad peer is not banned permanently. If it is dropped after repeated failures, it can be revived like any returning peer and keeps being tested.

---
### Network Monitoring Dashboard

A browser dashboard for watching the swarm. It is plain HTML, CSS and JavaScript (`dashboard/index.html`, `app.js`, `styles.css`) and needs no server or installation: open `index.html` in a browser.

It has two views:

- **Live**: reads the tracker's `http://<tracker-ip>:9001/status` once per second (2-second timeout) and shows how many peers are registered, alive, seeding, downloading and complete; a table of peers with address, role, a chunk progress bar and alive or dead status; a picture of the swarm; and an event list (peer joined, started receiving, finished, marked dead, returned, tracker unreachable). When the tracker cannot be reached, the last data stays visible but faded, with a warning.
- **Replay**: drop the peers' CSV logs (`logs\peerN.csv`, copied from all laptops, or the `.csv` files of one run in `experiments/results/.../logs/<run>/`) onto the page, or use **Load logs**. The dashboard rebuilds the run from the logs: which peer sent how many chunks to which, each downloader's sources, failed and rejected chunks, dropped and revived peers, and each download's time and file check. Play, pause, scrub and speed up (1×, 4×, 16×). Every peer's timeline starts at its own `DOWNLOAD_START`, because the laptops' clocks are not synchronised.

**Running it:**

```powershell
python -m tracker.tracker
```

```powershell
start .\dashboard\index.html
```

For a tracker on another laptop, add its LAN IP to the address: `index.html?tracker=192.168.1.20`. Port `9001` must be reachable through that laptop's firewall.

Add `?demo=1` to see the dashboard with made-up data and no tracker, for example to check it before a demo: `index.html?demo=1`.

**Limitation:** the tracker's `/status` reports how many chunks each peer holds, not which ones, so the Live view shows progress per peer but not chunk positions. Download speed in the Live view is estimated from that count. Replay shows the exact transfers, because it reads the peers' own logs.

---


### Peer Advertised IP Address

When peers run inside Docker containers, the tracker may see the container's Docker bridge or gateway address instead of the laptop's LAN IP address. This can prevent peers running on different laptops from connecting to each other.

To address this, the REGISTER message supports an optional `advertise_host` field:

- `peer_id`: Unique peer identifier.
- `port`: Peer listening port.
- `is_seed`: Whether the peer initially provides the complete file.
- `advertise_host`: Optional IPv4 or IPv6 address that other peers should use to reach this peer.

If `advertise_host` is not provided, the tracker maintains backward compatibility by using the peer's TCP connection source IP address.

**Address validation:**

The tracker validates advertised addresses using Python's `ipaddress` module.

- Invalid addresses are rejected with `ERROR bad_request`.
- Unspecified, multicast, and link-local addresses are rejected.
- By default, public addresses are rejected.
- The `ALLOW_PUBLIC_ADVERTISE` setting in `common/settings.py` controls whether public addresses are accepted. Its default value is `False`.

For multi-laptop Docker deployment, each peer should advertise its host laptop's LAN IP address rather than its internal Docker container IP. The peer reads this address from the `PEER_HOST` environment variable.

**Security limitation:** IP validation checks the format and address category, but it does not verify that a peer actually owns or can be reached at the advertised address. A malicious or incorrectly configured peer could advertise another address. This design is intended for a controlled, trusted LAN demonstration and does not provide peer authentication.

---
## Docker Deployment (Multi-Laptop Setup)

The project supports running the P2P swarm across three laptops using Docker containers.

### Deployment Architecture

The swarm consists of one tracker and five peers:

| Laptop | Components | Role |
|---|---|---|
| Laptop 1 | Tracker, Peer 1, Peer 2 | Seeder and downloader |
| Laptop 2 | Peer 3, Peer 4 | Downloaders |
| Laptop 3 | Peer 5 | Downloader |

The tracker runs on Laptop 1. All peers connect to it using Laptop 1's LAN IPv4 address.

### Prerequisites

Each laptop must have:

- Docker Desktop installed and running.
- The project repository cloned.
- The same project code and Docker image.
- Network connectivity to Laptop 1.

Laptop 1 additionally requires:

- `data/testfile.bin`
- `data/manifest.json`

Downloaders do not need their own copies of these files. They obtain the manifest and file chunks from the swarm.

### Build the Docker Image

Build the image separately on **each laptop** from the project root:

```powershell
docker build -f docker/Dockerfile -t p2p-file-share .
```

### Network Configuration

Find each laptop's LAN IPv4 address:

```powershell
ipconfig
```

Use the IPv4 address of Laptop 1 as the tracker address on Laptop 2 and Laptop 3.

Required inbound ports:

| Laptop | Port | Purpose |
|---|---:|---|
| Laptop 1 | 9000 | Tracker TCP communication |
| Laptop 1 | 9001 | Tracker HTTP status API |
| Laptop 1 | 9101, 9102 | Peer 1 and Peer 2 |
| Laptop 1 | 9103 | Bad peer (`tests/bad_peer.py`, S4 only) |
| Laptop 2 | 9101, 9102 | Peer 3 and Peer 4 |
| Laptop 3 | 9101 | Peer 5 |

Allow the required inbound connections through the host firewall. All laptops must be able to communicate over the LAN. Some Wi-Fi networks enable client isolation, which prevents devices from communicating directly.

### Starting the Swarm

Start the laptops in this order.

**1. Laptop 1 — Tracker, Peer 1 and Peer 2**

From the project root:

```powershell
.\docker\start_laptop1.ps1
```

Laptop 1 starts the tracker, waits for it to become available, starts Peer 1 as the seeder, waits for its chunks to be registered, and then starts Peer 2 as a downloader.

**2. Laptop 2 — Peer 3 and Peer 4**

Replace `LAPTOP1_IP` with Laptop 1's actual LAN IPv4 address:

```powershell
.\docker\start_laptop2.ps1 -TrackerIP "LAPTOP1_IP"
```

The script checks access to the tracker status API on port 9001 and tracker TCP port 9000 before starting both downloader peers.

**3. Laptop 3 — Peer 5**

```powershell
.\docker\start_laptop3.ps1 -TrackerIP "LAPTOP1_IP"
```

This script performs the same tracker connectivity checks before starting Peer 5.

The scripts automatically detect the local LAN IPv4 address. If necessary, it can be supplied explicitly using `-LanIP`.

### Resuming vs. Fresh Downloads

By default, downloader peers **keep** their saved progress in `data/<peer_id>/` (the `chunks/` folder and `manifest.json`). Starting a downloader again, whether by re-running its laptop script or with `docker restart p2p-peerN`, resumes the download: chunks already on disk are re-checked against the manifest, bad ones are deleted, and only the missing chunks are downloaded.

To deliberately start a completely fresh download, add `-Fresh`:

```powershell
.\docker\start_laptop1.ps1 -Fresh                          # clears Peer 2 only
.\docker\start_laptop2.ps1 -TrackerIP "LAPTOP1_IP" -Fresh  # clears Peer 3 and Peer 4
.\docker\start_laptop3.ps1 -TrackerIP "LAPTOP1_IP" -Fresh  # clears Peer 5
```

`-Fresh` removes the old container first and then deletes `data/<peer_id>/chunks`, `data/<peer_id>/manifest.json` and `data/<peer_id>/testfile.bin` for that laptop's downloaders. It deletes nothing else. It never affects the seeder (Peer 1), the shared `data/testfile.bin` or the shared `data/manifest.json`.

The deletion is done by the script on the host. The container itself is never started with `--fresh`, so a later `docker restart` resumes instead of wiping the peer again.

Use `-Fresh` before each repetition of an experiment that must measure a full download from zero. Omit it when testing resume after a failure.

### Monitoring the Swarm

Check running Docker containers:

```powershell
docker ps
```

View the tracker status endpoint from Laptop 1:

```text
http://localhost:9001/status
```

The endpoint provides information about registered peers and their status.

### Logs

All logs are written to the `logs\` folder in the project root **on each laptop**. The startup scripts create the folder if needed and bind-mount it into every container (tracker and peers) at `/app/logs`, so the files stay on the host when containers are removed or recreated.

| File | Written by | Contents |
|---|---|---|
| `logs\<peer_id>.csv` (e.g. `peer2.csv`) | Each peer, directly, while it runs | CSV event log: `timestamp, peer_id, event_type, details`. One row per event, such as `PEER_STARTED`, `CHUNK_RECEIVED`, `CHUNK_SENT`, `DOWNLOAD_COMPLETE` |
| `logs\<container>_<yyyyMMdd-HHmmss-fff>.log` (e.g. `p2p-tracker_20261122-143005-123.log`) | The scripts, just **before** they remove a container | That container's console output (`docker logs --timestamps`). Each line starts with Docker's UTC timestamp |

**Peer CSV logs** are written straight to the mounted folder, so they persist no matter how a container is stopped or removed.

**Console logs** are the only record of the tracker's activity (registrations, peers marked dead). Peers' console output is exported the same way. Docker deletes a container's console output together with the container, so the scripts save it first:

- `start_laptop1.ps1`, `start_laptop2.ps1` and `start_laptop3.ps1` save the output of each old container they replace.
- `stop_all.ps1` saves the output of every `p2p-*` container before removing them.

The file name's timestamp is the laptop's local time when the export ran. A container that has not existed yet, or that printed nothing, produces no file. If an export fails (for example, Docker is not responding or `logs\` is not writable), the script prints a warning and still removes the container.

> **Manual removal loses console logs.** Running `docker rm -f <container>` yourself, or removing containers in Docker Desktop, bypasses the export. That container's console output is lost; for the tracker, that is its only log. The peer CSV files are not affected. Always use the scripts to stop or replace containers. To save console output by hand first, run: `docker logs --timestamps p2p-tracker > tracker.log 2>&1` (in `cmd`; in Windows PowerShell 5.1 the `>` operator writes UTF-16).

#### Distinguishing experiment runs

The CSV files are **appended to**, never replaced, so one `peer2.csv` holds every run of `peer2` on that laptop. `-Fresh` deletes downloaded data but deliberately does not delete logs. To separate runs:

- **Recommended:** after each run, run `stop_all.ps1` on every laptop. Then move that laptop's `logs\` folder to a per-run folder, for example `experiments\results\S1_run3\laptop2\`. The next start creates a new, empty `logs\` folder.
- **Within one file:** every peer start writes a `PEER_STARTED` row, so a new run begins at each `PEER_STARTED`. For downloads, `DOWNLOAD_START` records `already_have` (0 for a fresh download, more than 0 for a resumed one), and `DOWNLOAD_COMPLETE` records the transfer time.
- In Docker runs the `fresh` field of `PEER_STARTED` is always `false`, even with `-Fresh`, because the scripts delete the data on the host instead of passing `--fresh` to the peer. Use `already_have` to tell fresh and resumed downloads apart.

Each laptop's logs use that laptop's clock, and the clocks are not synchronized. Compare durations measured on one peer, not timestamps from different laptops.

### Stopping the Swarm

Run the following command from the project root on each laptop:

```powershell
.\docker\stop_all.ps1
```

The cleanup script discovers and removes existing Docker containers whose names contain `p2p-`, including stopped containers. Before removing them, it saves each container's console output to `logs\` (see [Logs](#logs)).

It does not delete the project's `data/` directory or downloaded peer chunks. The next normal start resumes from them. Use `-Fresh` (see above) to discard them.

### Important Notes

- Each laptop must build or obtain the same Docker image independently.
- The tracker must be running before remote downloader peers are started.
- Peer containers use their host laptop's LAN IP as their advertised address so other laptops can connect to them.
- Docker container ports are mapped to the corresponding host ports.
- The multi-laptop deployment scripts have been prepared; end-to-end deployment and connectivity testing are still pending.