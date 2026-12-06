# Experiments

## Before Running S1–S4

- Keep all participating laptops plugged into power.
- Set Windows **Sleep** to **Never** for the duration of the experiments.
- The display does not need to stay on; it can turn off independently.

Modern Standby can pause or throttle peer processes. That distorts timing measurements and can trigger the 120-second no-progress timeout (`NO_PROGRESS_TIMEOUT`).

## How the Experiment Scripts Work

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

Generate the test data first (see [Quick Start](../README.md#quick-start)), then run from the repository root:

| Experiment | Command | Time (5 repeats) |
|---|---|---:|
| S1 Parallel downloading | `python -m experiments.run_s1_parallel` | about 4 min |
| S2 Peer failure | `python -m experiments.run_s2_failure` | about 5 min |
| S3 Network conditions | `python -m experiments.run_s3_netem` (needs Docker Desktop) | about 15 min |
| S4 Corrupted chunks | `python -m experiments.run_s4_corrupt` | about 4 min |
| Graphs | `python -m experiments.make_graphs` (needs `matplotlib`) | seconds |

Every script has `--help`. Common options: `--repeats N`, `--upload-rate MiB/s`, `--timeout s`.

Peers are named as in the real deployment: seeders `peer1`, `peer2`, …, then the downloader (for example `peer3` after two seeders), and `bad_peer` for the corrupting peer in S4.

## S1: Parallel Downloading

k seeders (`peer1` … `peerk`, k = 1, 2, 3 and 4, `--sources`) and one downloader, the next peer number (`peer2` … `peer5`). The **baseline is 1 source**, an ordinary client-server download. With k sources the ideal is k times faster. `summary.csv` reports the speedup and the efficiency (speedup / k).

## S2: Peer Failure

One downloader, three scenarios (`--scenarios`):

| Scenario | What happens | Measured |
|---|---|---|
| `baseline` | 2 seeders, nothing fails | reference time |
| `crash` | 2 seeders; at half the file (`--kill-at 0.5`) seeder `peer2` is killed (hard stop, like a crash) | extra time, time until the downloader drops `peer2` (`detect_s`) |
| `outage` | 1 seeder only; at half the file it is killed, stays down for `--outage` seconds (default 20), then restarts on the same port | stall (`stall_s`) and time from restart to the next chunk (`recovery_s`) |

Keep `--outage` well below 100 s: a download gives up after 120 s without a new chunk (see [Download Recovery and Chunk Ordering](design.md#download-recovery-and-chunk-ordering)).

## S3: Network Conditions

Two seeders and one downloader under each condition: `baseline`, `delay50`, `delay100` (netem delay in ms), `loss1`, `loss5` (packet loss in %). The values come from `NETEM_DELAY_MS` and `NETEM_LOSS_PERCENT` in `common/settings.py`.

Network emulation (`tc netem`) only exists on Linux. On Windows the script therefore starts one Docker container from the `p2p-file-share` image (build it first, see [Build the Docker Image](deployment.md#build-the-docker-image)) with the `NET_ADMIN` capability, mounts the repository and runs the experiment inside. `experiments/netem_on.sh` and `netem_off.sh` add and remove the condition on the container's loopback device. Results appear in `experiments/results/` on the host as usual.

On loopback, netem acts on both directions: a 50 ms delay adds about 100 ms to the round-trip time, and loss applies to packets in both directions. Inside the container the loopback MTU is set to 1500 bytes, as on Ethernet.

On a Linux machine, run it directly as root: `sudo python3 -m experiments.run_s3_netem --inside`. The netem scripts can also be used by hand there: `sudo sh experiments/netem_on.sh 100 0 eth0`.

## S4: Corrupted Chunk Handling

One downloader, one good seeder and a second source:

- `baseline`: a second **good** seeder.
- `bad20`, `bad50`: `tests/bad_peer.py` corrupting 20% or 50% of its chunks (`--rates`).

The bad peer picks its corrupted chunks with random seed 42, so the script knows exactly which chunks are bad. It checks that every rejected chunk was really corrupted (`rejected_all_really_corrupt`), that none was accepted (`bad_chunks_accepted` must be 0), and that the final file hash is correct.

`--bad-only` adds one run per rate with the bad peer as the **only** source. The download must then end with `DOWNLOAD_FAILED` after 120 s instead of accepting bad data or retrying forever. Each of these runs takes over 2 minutes.

## Graphs

```powershell
python -m experiments.make_graphs
```

This draws the newest results of every experiment into PNG files next to its `summary.csv`: download time per configuration (with the ideal line for S1), a timeline of chunks received for the S2 scenarios, and detected corrupted chunks for S4. It needs `matplotlib` (`python -m pip install matplotlib`), the only package outside the standard library. The experiments themselves do not need it.

## Results From the Real 3-Laptop Swarm

The scripts above run on one laptop. To include results from the real Docker swarm, run the scenario by hand (for example stop the seeder with `docker stop p2p-peer1` during a download, then `docker start p2p-peer1`). Afterwards copy every laptop's `logs\` folder into one folder, for example `experiments\results\real\run1\laptop2\`, and summarise all downloads in it:

```powershell
python -m experiments.lab analyze experiments\results\real\run1
```

This writes `real_runs.csv` in that folder, with the same metrics as the local runs. Each laptop's clock is used only for that laptop's own durations.

## The Bad Peer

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

Allow inbound TCP port **9103** through Laptop 1's firewall (see the port table in [Docker Deployment](deployment.md#network-configuration)). Check `http://LAPTOP1_IP:9001/status`: `bad_peer` must be listed with host `LAPTOP1_IP` and port `9103`. If `PEER_HOST` is not a valid IP address, the bad peer stops with an error. If the tracker refuses the address (for example a public IP), registration fails with a hint.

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
