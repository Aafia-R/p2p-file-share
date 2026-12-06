# Dashboard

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
