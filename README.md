# P2P File Share

A peer-to-peer file distribution system in Python, with failure recovery. A central tracker helps peers find each other. Peers download a file in chunks **from several peers at once**, verify every chunk with **SHA-256**, and keep going when peers crash, restart or send corrupted data.

Built for a Computer Networks course project. Standard library only: no packages to install for the system itself.

## Features

- **Tracker-based discovery:** registration, heartbeats, peer lists, and dead-peer detection (15 s without a heartbeat)
- **Parallel download:** 256 chunks of 256 KiB, fetched from all available peers; downloaders also serve the chunks they already hold
- **Integrity:** every chunk and the whole file are checked against a SHA-256 manifest, and corrupted chunks are rejected and fetched again
- **Failure recovery:** retries from other peers, dropping and reviving failed peers, and resuming after a restart
- **Efficient transfers:** each download worker reuses one TCP connection for its chunk requests
- **Deployment:** Docker scripts for a 5-peer swarm on 3 laptops
- **Dashboard:** a live view of the swarm, plus replay of finished runs from the peers' logs
- **Experiments:** reproducible scripts for parallelism, failures, network delay and loss, and corruption

## How It Works

```text
                 ┌──────────────┐
      REGISTER   │   Tracker    │   GET_PEERS
      HEARTBEAT  │  TCP 9000    │   PEER_LIST
   ┌────────────►│  HTTP 9001 ◄─┼──── dashboard
   │             └──────────────┘
   │
┌──┴─────┐   HAVE / REQUEST_CHUNK / CHUNK    ┌────────┐
│ peer 1 │◄──────────────────────────────────►│ peer 2 │
│ (seed) │◄───────────┐          ┌──────────►│        │
└────────┘            ▼          ▼           └────────┘
                    ┌──────────────┐
                    │ peer 3 … 5   │   file data flows only between peers
                    └──────────────┘
```

1. A **seeder** has the whole file; a **downloader** registers with the tracker and gets the list of peers.
2. It fetches the **manifest** (the size and SHA-256 of every chunk), asks each peer which chunks it has (`HAVE`), and requests chunks from all of them in parallel.
3. Every chunk is verified before it is saved and served to others. At the end, the whole file is verified.

Details: [protocol](docs/protocol.md) · [design and configuration](docs/design.md).

## Quick Start

Requirements: **Python 3.9+**. Run every command from the repository root.

```powershell
python -m tools.make_test_file      # creates data/testfile.bin (64 MiB)
python -m tools.make_manifest       # creates data/manifest.json
```

Then, each in its own terminal:

```powershell
python -m tracker.tracker
```
```powershell
python -m peer.peer --id peer1 --port 9101 --seed
```
```powershell
python -m peer.peer --id peer2 --port 9102
```

`peer2` downloads the file into `data/peer2/testfile.bin` and then keeps serving it. Add more downloaders with other IDs and ports. Check the result:

```powershell
python -m tools.verify_file data/peer2/testfile.bin
```

Open `dashboard/index.html` in a browser to watch the swarm. Restarting a downloader resumes its download; add `--fresh` to start from zero.

## Running on Three Laptops

Docker scripts start one tracker and five peers:

| Laptop | Runs |
|---|---|
| 1 | tracker, `peer1` (seeder), `peer2` |
| 2 | `peer3`, `peer4` |
| 3 | `peer5` |

```powershell
docker build -f docker/Dockerfile -t p2p-file-share .
.\docker\start_laptop1.ps1                            # on laptop 1
.\docker\start_laptop2.ps1 -TrackerIP "LAPTOP1_IP"    # on laptop 2
.\docker\start_laptop3.ps1 -TrackerIP "LAPTOP1_IP"    # on laptop 3
.\docker\stop_all.ps1                                 # on each laptop, to stop
```

Firewall ports, logs, resuming and `-Fresh`: see [Docker deployment](docs/deployment.md).

## Results

Four experiments, each repeated 5 times on one machine, with every peer's upload limited to 4 MiB/s. All 95 downloads finished with a correct file hash, and no corrupted chunk was ever accepted.

| Experiment | Result |
|---|---|
| **S1** Parallel sources | 1 → 4 sources: 16.4 s → 4.2 s (**3.9× faster**) |
| **S2** Peer failure | A crashed source is detected in **2.0 s** with no stall; when the only source restarts, the download resumes **5.1 s** later |
| **S3** Network conditions | +50 ms delay: 1.6× slower; +100 ms: 2.7×; 5% packet loss: 1.4× |
| **S4** Corrupted chunks | All corrupted chunks rejected and fetched again from a good peer |

<p>
<img src="experiments/results/s1_parallel/20261206-164056/s1_download_time.png" width="48%">
<img src="experiments/results/s2_failure/20261206-164407/s2_timeline.png" width="48%">
</p>
<p>
<img src="experiments/results/s3_netem/20261206-115246/s3_download_time.png" width="48%">
<img src="experiments/results/s4_corrupt/20261206-164934/s4_corruption.png" width="48%">
</p>

Reusing one connection per worker for chunk requests made downloads **3.5–4× faster under network delay** than opening a new TCP connection for every chunk (45.8 s → 13.2 s at 50 ms).

To reproduce the results and for full details, see [experiments](docs/experiments.md). Raw results and every peer's log are in `experiments/results/`.

## Tests

```powershell
python -m unittest discover -s tests -p "test_*.py"
```

This runs the full suite: message framing, tracker, logger, upload server, peer process, a whole swarm of real processes, the Docker start scripts, and the scripted end-to-end download tests (`tests/test_download.py`). See [tools and testing](docs/tools-and-testing.md).

## Project Structure

```text
common/       message framing and shared settings
tracker/      tracker (TCP 9000) and /status endpoint (HTTP 9001)
peer/         peer process, download engine, scheduler, upload server, storage, logger
tools/        make the test file and manifest, verify a file
dashboard/    browser dashboard (Live and Replay)
docker/       Dockerfile and start/stop scripts for three laptops
experiments/  S1–S4 scripts, network emulation, graphs, results
tests/        unit, integration and end-to-end tests
docs/         protocol, design, deployment, experiments, dashboard, tools and testing
```

## Limitations

- The file size and chunk layout are fixed project settings (64 MiB, 256 chunks).
- Designed for a trusted LAN: manifests are not signed and peers are not authenticated.
- A single tracker: running downloads continue without it, but new peers cannot be found.
- A worker has one request outstanding at a time, so each chunk still waits about one round trip.

## License

MIT. See [LICENSE](LICENSE).
