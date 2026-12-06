# Docker Deployment (Three Laptops)

The project supports running the P2P swarm across three laptops using Docker containers.

## Deployment Architecture

The swarm consists of one tracker and five peers:

| Laptop | Components | Role |
|---|---|---|
| Laptop 1 | Tracker, Peer 1, Peer 2 | Seeder and downloader |
| Laptop 2 | Peer 3, Peer 4 | Downloaders |
| Laptop 3 | Peer 5 | Downloader |

The tracker runs on Laptop 1. All peers connect to it using Laptop 1's LAN IPv4 address.

## Prerequisites

Each laptop must have:

- Docker Desktop installed and running.
- The project repository cloned.
- The same project code and Docker image.
- Network connectivity to Laptop 1.

Laptop 1 additionally requires:

- `data/testfile.bin`
- `data/manifest.json`

Downloaders do not need their own copies of these files. They obtain the manifest and file chunks from the swarm.

## Build the Docker Image

Build the image separately on **each laptop** from the project root:

```powershell
docker build -f docker/Dockerfile -t p2p-file-share .
```

## Network Configuration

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

## Starting the Swarm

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

## Resuming vs. Fresh Downloads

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

## Monitoring the Swarm

Check running Docker containers:

```powershell
docker ps
```

View the tracker status endpoint from Laptop 1:

```text
http://localhost:9001/status
```

The endpoint provides information about registered peers and their status.

## Logs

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

### Distinguishing experiment runs

The CSV files are **appended to**, never replaced, so one `peer2.csv` holds every run of `peer2` on that laptop. `-Fresh` deletes downloaded data but deliberately does not delete logs. To separate runs:

- **Recommended:** after each run, run `stop_all.ps1` on every laptop. Then move that laptop's `logs\` folder to a per-run folder, for example `experiments\results\S1_run3\laptop2\`. The next start creates a new, empty `logs\` folder.
- **Within one file:** every peer start writes a `PEER_STARTED` row, so a new run begins at each `PEER_STARTED`. For downloads, `DOWNLOAD_START` records `already_have` (0 for a fresh download, more than 0 for a resumed one), and `DOWNLOAD_COMPLETE` records the transfer time.
- In Docker runs the `fresh` field of `PEER_STARTED` is always `false`, even with `-Fresh`, because the scripts delete the data on the host instead of passing `--fresh` to the peer. Use `already_have` to tell fresh and resumed downloads apart.

Each laptop's logs use that laptop's clock, and the clocks are not synchronized. Compare durations measured on one peer, not timestamps from different laptops.

## Stopping the Swarm

Run the following command from the project root on each laptop:

```powershell
.\docker\stop_all.ps1
```

The cleanup script discovers and removes existing Docker containers whose names contain `p2p-`, including stopped containers. Before removing them, it saves each container's console output to `logs\` (see [Logs](#logs)).

It does not delete the project's `data/` directory or downloaded peer chunks. The next normal start resumes from them. Use `-Fresh` (see above) to discard them.

## Important Notes

- Each laptop must build or obtain the same Docker image independently.
- The tracker must be running before remote downloader peers are started.
- Peer containers use their host laptop's LAN IP as their advertised address so other laptops can connect to them.
- Docker container ports are mapped to the corresponding host ports.
