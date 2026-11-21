
# Peer-to-Peer File Sharing System

A Python-based peer-to-peer file sharing system developed as a Computer Networks course project.

The system uses a central tracker for peer discovery while peers exchange file chunks directly with one another. Files are divided into chunks, verified using SHA-256 hashes, and downloaded from multiple peers.

---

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
4. **Dashboard:** Displays active peers, download progress, and chunk availability.

The tracker coordinates peer discovery, but file data is transferred directly between peers.

---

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
│   └── index.html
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
│   ├── dummy_peer.py
│   ├── test_messages.py
│   ├── bad_peer.py
│   ├── dummy_seeder.py
│   └── dummy_downloader.py
│
├── docker/
│   ├── Dockerfile
│   ├── start_laptop1.ps1
│   ├── start_laptop2.ps1
│   └── start_laptop3.ps1
│
├── experiments/
│   ├── run_s1_parallel.py
│   ├── run_s4_corrupt.py
│   ├── run_s2_failure.py
│   ├── run_s3_netem.py
│   ├── netem_on.sh
│   ├── netem_off.sh
│   ├── make_graphs.py
│   └── results/
│
├── report/
│   ├── section_part1.md
│   ├── section_part2.md
│   ├── section_part3.md
│   └── slides/
│
├── data/
├── logs/
└── captures/
```

The `data/`, `logs/`, and `captures/` directories contain generated or runtime files and are not committed to Git.

Empty directories that need to be tracked should contain a `.gitkeep` file.

---

## 3. Shared Project Configuration

All common configuration values are maintained in:

`common/settings.py`

This prevents different project components from using inconsistent values.

### Network Configuration

| Setting | Value | Purpose |
|---|---:|---|
| TRACKER_HOST | localhost by default | Tracker address |
| TRACKER_PORT | 9000 | Tracker listening port |
| PEER_PORTS | 9101, 9102 | Peer ports on each laptop |

`TRACKER_HOST` can be overridden through an environment variable:

```python
TRACKER_HOST = os.environ.get("TRACKER_HOST", "localhost")
```

`localhost` refers to the current machine or network namespace. When using multiple laptops or Docker containers, the tracker address must be configured appropriately.

### File and Chunk Configuration

| Setting | Value | Purpose |
|---|---:|---|
| FILE_NAME | testfile.bin | Test file name |
| FILE_SIZE | 64 MiB | Original file size |
| CHUNK_SIZE | 256 KiB | Size of each chunk |
| NUM_CHUNKS | 256 | Total number of chunks |
| HASH_ALGO | sha256 | Integrity verification |

The file is divided into 256 chunks:

```python
NUM_CHUNKS = FILE_SIZE // CHUNK_SIZE
```

Each chunk receives its own SHA-256 hash.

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
| MISSED_HEARTBEATS | 3 | Missed heartbeats before removal |
| PEER_TIMEOUT | 15 seconds | Peer removal timeout |
| REQUEST_TIMEOUT | 3 seconds | Chunk request timeout |
| HAVE_REFRESH_INTERVAL | 2 seconds | Chunk availability refresh |
| MAX_PENDING_PER_PEER | 2 | Maximum waiting requests per peer |

A peer is considered inactive after three missed heartbeats.

### Transfer Configuration

| Setting | Value | Purpose |
|---|---:|---|
| BUFFER_SIZE | 64 KiB | Maximum bytes requested in one socket read |
| MAX_RETRIES | 3 | Total attempts per chunk |

`BUFFER_SIZE` is not the chunk size. A 256 KiB chunk can require multiple socket reads.

`MAX_RETRIES = 3` means three attempts in total, including the initial attempt. Timeouts and hash-verification failures both count as failed attempts.

The downloader should try another peer when possible. If all attempts fail, the chunk should return to the pending queue rather than immediately terminating the entire download.

### Network Experiment Configuration

| Setting | Values |
|---|---|
| NETEM_DELAY_MS | 50 ms, 100 ms |
| NETEM_LOSS_PERCENT | 1%, 5% |

These values are experiment configurations. Network conditions are applied separately through the network emulation scripts.

---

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
2. A JSON header.
3. An optional binary payload.

The 4-byte prefix uses network byte order (big-endian).

The JSON header contains a `data_length` field specifying the size of the binary payload.

The sender calculates `data_length` automatically.

Control messages have an empty payload (`b""`).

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

#### Peer <-> Tracker

| Message | Purpose |
|---|---|
| REGISTER | Peer registers with tracker |
| REGISTER_ACK | Tracker acknowledges registration |
| HEARTBEAT | Peer reports that it is alive |
| GET_PEERS | Peer requests available peers |
| PEER_LIST | Tracker returns available peers |

#### Peer <-> Peer

| Message | Purpose |
|---|---|
| HAVE | Peer advertises available chunks |
| GET_MANIFEST | Peer requests the file manifest |
| MANIFEST | Seeder or peer returns the manifest |
| REQUEST_CHUNK | Peer requests a particular chunk |
| CHUNK | Peer sends the requested chunk |

#### General

| Message | Purpose |
|---|---|
| ERROR | Communicates an error condition |

### Important Header Fields

| Message | Fields |
|---|---|
| REGISTER | peer_id, host, port |
| HEARTBEAT | peer_id, chunks_count |
| GET_PEERS | peer_id |
| PEER_LIST | peers |
| HAVE | peer_id, chunks |
| GET_MANIFEST | peer_id |
| MANIFEST | manifest |
| REQUEST_CHUNK | request_id, chunk_id |
| CHUNK | request_id, chunk_id, data_length |
| ERROR | request_id, code, message |

The binary chunk data is sent after the JSON header, not embedded inside JSON.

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

### Error Handling Contract for Teammates

Peer communication can fail in different ways:

| Exception | Meaning | Required handling |
|---|---|---|
| ConnectionError | Connection closed before a complete message arrived | Mark peer failed and retry |
| socket.timeout | Socket operation exceeded its timeout | Mark peer failed and retry |
| ValueError | Invalid or malformed message | Reject message and treat peer as failed |

`socket.timeout` is different from `ConnectionError`. Download and upload components must catch both exceptions where appropriate.

A malformed message should not crash the overall peer process. It should be rejected and handled as a peer communication failure.

---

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

---

## 6. Tracker Behaviour

The tracker maintains a record of active peers.

Each peer registers with the tracker and periodically sends heartbeats.

The heartbeat includes the number of chunks currently held by that peer.

The tracker:

- Accepts peer registration.
- Returns the available peer list.
- Receives heartbeat updates.
- Tracks peer activity.
- Removes peers after three missed heartbeats.
- Exposes current swarm information through `/status`.

The dashboard polls `/status` once per second.

It displays:

- Online peers.
- Peer status.
- Download progress.
- Chunk availability.
- A 256-box chunk grid.
- Failed or inactive peers in red.

---

## 7. Experiments

### S1: Parallel Downloading

Measure the effect of increasing the number of download sources.

Test with:

- 1 source
- 2 sources
- 3 sources
- 4 sources

Compare download time and throughput.

### S4: Corrupted Chunk Handling

Use `tests/bad_peer.py` to simulate a peer that sends corrupted chunk data.

Verify that:

- SHA-256 verification detects corrupted chunks.
- The invalid chunk is rejected.
- The downloader retries the chunk.
- A correct copy can be obtained from another peer when available.

### S2: Peer Failure

Stop a peer during a download.

Verify that the downloader can recover and obtain missing chunks from other peers.

### S3: Network Conditions

Apply network emulation using:

- 50 ms and 100 ms delays.
- 1% and 5% packet loss.

Compare the system's performance under different network conditions.

---

## 8. Testing and Integration

Planned communication tests in `tests/test_messages.py`:

1. Successful 256 KiB binary payload round trip.
2. Successful control message without a payload.
3. `ConnectionError` when the connection closes before a complete message arrives.
4. Rejection of an oversized `data_length`.
5. Rejection of a message header missing `type`.
6. Correct reconstruction of messages delivered in fragmented TCP reads.

Integration checkpoints:

- Seeder and downloader reconstruct a file with the correct SHA-256 hash.
- Fresh repository clone builds and runs successfully.
- One seeder and three downloaders can transfer from multiple sources.
- A peer can stop during a download without preventing completion.
- Docker setup works across laptops.

---

## 9. Git Workflow

The project uses separate branches for individual parts.

Current branches:

- `main`
- `part1-tracker`
- `part2-download`
- `part3-upload`

Work should be committed to the appropriate feature branch, not directly to `main`.

### Update Your Branch

```bash
git fetch origin
git switch part1-tracker
git pull
```

### Commit Your Changes

```bash
git add .
git commit -m "Describe your changes"
git push
```

### Integrate Part 1 Into Another Part

For a teammate working on Part 2:

```bash
git fetch origin
git switch part2-download
git merge origin/part1-tracker
```

For Part 3:

```bash
git fetch origin
git switch part3-upload
git merge origin/part1-tracker
```

Shared interfaces and configuration should be integrated early enough that teammates can implement against the same contracts.

---



## 11. .gitignore

Generated files and runtime data should not be committed.

```gitignore
data/
logs/
captures/
__pycache__/
*.pyc
.venv/
```

---

## 12. Project Goals

The final system should demonstrate:

- Reliable peer discovery.
- Direct peer-to-peer data transfer.
- Parallel downloading from multiple sources.
- Chunk integrity verification.
- Recovery from peer failures.
- Performance evaluation under different network conditions.
- Monitoring through a live dashboard.


 ---
 ---
## File Generation and Verification Tools

The project includes three Python utilities for generating test files, creating chunk manifests, and verifying file integrity.

### 1. Test File Generator

File: `tools/make_test_file.py`

Generates a deterministic 64 MiB binary test file.

- Output: `data/testfile.bin`
- File size: 64 MiB (67,108,864 bytes)
- Generates data in 1 MiB blocks to avoid loading the entire file into memory.
- Uses a fixed random seed (`42`) for repeatability within the same Python version.

Run from the repository root:

```powershell
python -m tools.make_test_file
```

### 2. Manifest Generator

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

### 3. File Verification Tool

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
| 2 | Missing required command-line argument |

### Testing Results

The following normal-case checks have been completed successfully:

- Generated the 64 MiB test file.
- Generated a manifest containing 256 chunk hashes.
- Verified all 256 chunks against the original file.
- Confirmed that the overall file hash matches.

Reference file hash for the generated test file:

`45581d305941fbabc46eac1027f88e99fdc8dfd3de474343dc93a61766d2fd61`

### Execution Convention

Project Python modules should be executed from the repository root using module execution (`python -m`) to ensure imports from `common` resolve correctly.

