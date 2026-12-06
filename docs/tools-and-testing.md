# Tools and Testing

## Tools

The project includes three Python utilities for generating test files, creating chunk manifests, and verifying file integrity.

### Test File Generator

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

### Manifest Generator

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

### File Verification Tool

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

### Reference Hash

The generated test file always has this SHA-256 (with the same Python version):

```text
45581d305941fbabc46eac1027f88e99fdc8dfd3de474343dc93a61766d2fd61
```

### Execution Convention

Project Python modules should be executed from the repository root using module execution (`python -m`) to ensure imports from `common` resolve correctly.

## Tests

### Full Test Suite

Most tests need `data/testfile.bin` and `data/manifest.json`, so generate them first (see [Quick Start](../README.md#quick-start)). Then, from the repository root:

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
