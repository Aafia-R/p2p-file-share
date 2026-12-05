"""experiments/lab.py

Shared code for the experiment scripts (run_s1_parallel.py ... run_s4_corrupt.py).

Two ways to get results:

1. LOCAL runs (automatic). A Session starts the real tracker code (in this
   process, on 127.0.0.1) and real peer processes (experiments/exp_peer.py) on
   this machine, runs every configuration several times, and saves:

       experiments/results/<experiment>/<date-time>/
           config.json   settings, arguments, Python version, git commit
           runs.csv      one row per run (download time, failures, ...)
           summary.csv   mean / std / min / max per configuration
           logs/<run>/   every peer's CSV log, console output, tracker log

   Each peer's upload is limited (--upload-rate, default 4 MiB/s), so a
   loopback swarm behaves like a network with limited bandwidth.

2. REAL logs from the 3-laptop Docker swarm. Copy every laptop's "logs" folder
   into one folder, then:

       python -m experiments.lab analyze <folder>

   Every downloader run found in the CSV logs (a run starts at PEER_STARTED)
   is summarised into <folder>/real_runs.csv. Each run_s*.py script also
   accepts --analyze <folder>, which does the same.

The scripts only read the peers' CSV logs (peer/logger.py), so the numbers
come from exactly the events the peers record themselves.
"""

import csv
import json
import os
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from common import settings  # noqa: E402
from common.settings import FILE_NAME, FILE_SIZE, NUM_CHUNKS  # noqa: E402

DATA_DIR = os.path.join(ROOT, "data")
RESULTS_DIR = os.path.join(ROOT, "experiments", "results")
PEER_SCRIPT = os.path.join(ROOT, "experiments", "exp_peer.py")

MIB = 1024 * 1024
FILE_MIB = FILE_SIZE / MIB

DEFAULT_REPEATS = 5
DEFAULT_UPLOAD_RATE = 4.0      # MiB/s per peer: 64 MiB from one source takes about 16 s
DEFAULT_TIMEOUT = 300          # seconds a single download may take before the run is failed
TRACKER_PORT = 19700           # experiment ports are far from the real 9000/91xx ports
FIRST_PEER_PORT = 19710


# ------------------------------------------------------------------ helpers
def require_test_data():
    missing = [n for n in (FILE_NAME, "manifest.json")
               if not os.path.isfile(os.path.join(DATA_DIR, n))]
    if missing:
        sys.exit(f"missing data/{' and data/'.join(missing)}. Run first:\n"
                 f"  python -m tools.make_test_file\n  python -m tools.make_manifest")


def _link_or_copy(src, dst):
    try:
        os.link(src, dst)                     # instant, no 64 MiB copy
    except OSError:
        shutil.copy(src, dst)                 # other drive or file system


def _git_commit():
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT,
                             capture_output=True, text=True, timeout=5)
        return out.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def write_csv(path, rows):
    fields = []
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(key)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


# ------------------------------------------------------------- reading logs
def read_events(path):
    """A peer's CSV log -> [{"ts", "peer", "type", "d"}, ...]. Rows that are
    being written right now (or are broken) are skipped."""
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    except OSError:
        return []
    events = []
    for r in rows:
        try:
            details = json.loads(r["details"]) if r.get("details") else {}
            events.append({"ts": float(r["timestamp"]), "peer": r["peer_id"],
                           "type": r["event_type"], "d": details})
        except (KeyError, TypeError, ValueError):
            continue
    return events


def split_runs(events):
    """One CSV can hold many runs of the same peer: each starts at PEER_STARTED."""
    runs, current = [], []
    for e in events:
        if e["type"] == "PEER_STARTED" and current:
            runs.append(current)
            current = []
        current.append(e)
    if current:
        runs.append(current)
    return runs


def summarize_download(events, after=None):
    """Download metrics from one downloader run's events. None if this run has
    no DOWNLOAD_START (e.g. a seeder). `after`: ignore events before this time.

    seconds          transfer time logged by download.py (DOWNLOAD_COMPLETE)
    throughput       file size / seconds
    longest_gap_s    longest time without a new chunk (a stall)
    hash_failures    chunks rejected because the SHA-256 did not match
    """
    if after is not None:
        events = [e for e in events if e["ts"] >= after]
    starts = [e for e in events if e["type"] == "DOWNLOAD_START"]
    if not starts:
        return None
    start = starts[-1]
    events = [e for e in events if e["ts"] >= start["ts"]]
    received = [e for e in events if e["type"] == "CHUNK_RECEIVED"]
    failed = [e for e in events if e["type"] == "CHUNK_FAILED"]
    end = next((e for e in events if e["type"] in ("DOWNLOAD_COMPLETE", "DOWNLOAD_FAILED")), None)

    ok = bool(end and end["type"] == "DOWNLOAD_COMPLETE" and end["d"].get("file_hash_ok"))
    seconds = None
    if end is not None:
        seconds = end["d"].get("download_seconds", end["d"].get("seconds"))
    if seconds is None and received:
        seconds = round(received[-1]["ts"] - start["ts"], 3)

    times = [start["ts"]] + [e["ts"] for e in received]
    gaps = [b - a for a, b in zip(times, times[1:])]
    reasons = Counter(e["d"].get("reason", "?") for e in failed)
    sources = Counter(e["d"].get("from", "?") for e in received)

    return {
        "ok": ok,
        "seconds": seconds,
        "throughput_mib_s": round(FILE_MIB / seconds, 3) if ok and seconds else None,
        "chunks_received": len(received),
        "already_had": start["d"].get("already_have", 0),
        "chunks_by_source": json.dumps(dict(sorted(sources.items()))),
        "hash_failures": reasons.get("hash_mismatch", 0),
        "other_failures": sum(n for r, n in reasons.items() if r != "hash_mismatch"),
        "failure_reasons": json.dumps(dict(sorted(reasons.items()))),
        "peers_dropped": sum(1 for e in events if e["type"] == "PEER_DROPPED"),
        "peers_revived": sum(1 for e in events if e["type"] == "PEER_REVIVED"),
        "longest_gap_s": round(max(gaps), 3) if gaps else None,
        "start_ts": start["ts"],
        "end_ts": end["ts"] if end else None,
        "fail_reason": end["d"].get("reason") if end and not ok else None,
    }


def aggregate(rows, key, metrics):
    """Group rows by `key` (keeping first-seen order) and give n, ok and
    mean / std / min / max of each metric over the SUCCESSFUL runs."""
    groups = {}
    for row in rows:
        groups.setdefault(row[key], []).append(row)
    out = []
    for value, group in groups.items():
        good = [r for r in group if r.get("ok")]
        summary = {key: value, "runs": len(group), "ok_runs": len(good)}
        for m in metrics:
            values = [float(r[m]) for r in good if r.get(m) not in (None, "")]
            summary[f"{m}_mean"] = round(statistics.mean(values), 3) if values else None
            summary[f"{m}_std"] = round(statistics.stdev(values), 3) if len(values) > 1 else 0.0 if values else None
            summary[f"{m}_min"] = round(min(values), 3) if values else None
            summary[f"{m}_max"] = round(max(values), 3) if values else None
        out.append(summary)
    return out


def analyze_real_logs(folder, out_path=None):
    """Summarise every downloader run in the CSV logs under `folder`
    (searched recursively, e.g. one sub-folder per laptop)."""
    rows = []
    for dirpath, _, files in os.walk(folder):
        for name in sorted(files):
            if not name.endswith(".csv") or name in ("real_runs.csv", "runs.csv", "summary.csv"):
                continue
            path = os.path.join(dirpath, name)
            for i, run in enumerate(split_runs(read_events(path)), 1):
                s = summarize_download(run)
                if s is None:
                    continue
                rows.append({"log": os.path.relpath(path, folder), "run": i,
                             "peer": run[0]["peer"],
                             "started": time.strftime("%Y-%m-%d %H:%M:%S",
                                                      time.localtime(s["start_ts"])),
                             **s})
    out_path = out_path or os.path.join(folder, "real_runs.csv")
    if rows:
        write_csv(out_path, rows)
    print(f"{len(rows)} downloader run(s) found in {folder}")
    for r in rows:
        status = "OK " if r["ok"] else "FAIL"
        speed = f"{r['throughput_mib_s']} MiB/s" if r["throughput_mib_s"] else r["fail_reason"]
        print(f"  {status} {r['log']} run {r['run']}  {r['seconds']} s  ({speed}), "
              f"hash failures {r['hash_failures']}, longest stall {r['longest_gap_s']} s, "
              f"chunks by source {r['chunks_by_source']}")
    if rows:
        print(f"saved: {out_path}")
    return rows


# --------------------------------------------------------- in-process tracker
class Tracker:
    """The REAL tracker code (tracker.handle_client, tracker.cleanup_loop)
    behind a listener on 127.0.0.1 only. Its console messages go to
    tracker.log in the current run's log folder."""

    _cleanup_started = False

    def __init__(self, port=TRACKER_PORT):
        import tracker.tracker as tracker_mod
        self.mod = tracker_mod
        self.port = port
        self._log = None
        self._log_lock = threading.Lock()
        self._sock = None

    def _print(self, *args, **kwargs):
        with self._log_lock:
            if self._log is not None:
                stamp = time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}"
                self._log.write(f"{stamp} " + " ".join(str(a) for a in args) + "\n")
                self._log.flush()

    def start(self):
        self.mod.print = self._print
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", self.port))
        self._sock.listen(128)
        threading.Thread(target=self._accept_loop, name="exp-tracker", daemon=True).start()
        if not Tracker._cleanup_started:
            Tracker._cleanup_started = True
            threading.Thread(target=self.mod.cleanup_loop, daemon=True).start()

    def _accept_loop(self):
        while True:
            try:
                conn, addr = self._sock.accept()
            except OSError:
                return
            threading.Thread(target=self.mod.handle_client, args=(conn, addr),
                             daemon=True).start()

    def reset(self, log_path):
        """New run: forget all peers and log to a new file."""
        with self.mod.peers_lock:
            self.mod.peers.clear()
        with self._log_lock:
            if self._log is not None:
                self._log.close()
            self._log = open(log_path, "a", encoding="utf-8")

    def peer(self, peer_id):
        with self.mod.peers_lock:
            info = self.mod.peers.get(peer_id)
            return dict(info) if info else None

    def stop(self):
        if self._sock is not None:
            self._sock.close()
        with self._log_lock:
            if self._log is not None:
                self._log.close()
                self._log = None


# ------------------------------------------------------------ session / run
class Session:
    """One experiment session: a results folder, a temporary working folder
    and one tracker. Use `with Session(...) as session:`."""

    def __init__(self, name, args, extra=None):
        require_test_data()
        self.name = name
        stamp = time.strftime("%Y%m%d-%H%M%S")
        self.dir = os.path.join(RESULTS_DIR, name, stamp)
        self.logs_dir = os.path.join(self.dir, "logs")
        os.makedirs(self.logs_dir)
        self.args = args
        self.workdir = tempfile.mkdtemp(prefix=f"exp_{name}_")
        self.data_dir = os.path.join(self.workdir, "data")
        os.makedirs(self.data_dir)
        for n in (FILE_NAME, "manifest.json"):
            _link_or_copy(os.path.join(DATA_DIR, n), os.path.join(self.data_dir, n))
        self.run_count = 0
        self.tracker = Tracker()
        self.tracker.start()
        config = {
            "experiment": name,
            "started": time.strftime("%Y-%m-%d %H:%M:%S"),
            "arguments": args,
            "settings": {k: getattr(settings, k) for k in dir(settings) if k.isupper()},
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "git_commit": _git_commit(),
            **(extra or {}),
        }
        with open(os.path.join(self.dir, "config.json"), "w", encoding="utf-8") as f:
            json.dump(config, f, indent=2)
        print(f"results folder: {os.path.relpath(self.dir, ROOT)}")

    def run(self, label, repeat):
        self.run_count += 1
        return Run(self, f"{label}_r{repeat}", self.run_count)

    def save(self, rows, summary):
        write_csv(os.path.join(self.dir, "runs.csv"), rows)
        write_csv(os.path.join(self.dir, "summary.csv"), summary)
        print(f"\nsaved: {os.path.relpath(os.path.join(self.dir, 'runs.csv'), ROOT)}")
        print(f"saved: {os.path.relpath(os.path.join(self.dir, 'summary.csv'), ROOT)}")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.tracker.stop()
        shutil.rmtree(self.workdir, ignore_errors=True)
        return False


class Run:
    """One run: its own log folder and peer processes. Use `with session.run(...)`;
    every process is killed when the block ends."""

    def __init__(self, session, name, index):
        self.session = session
        self.name = name
        self.log_dir = os.path.join(session.logs_dir, name)
        os.makedirs(self.log_dir)
        session.tracker.reset(os.path.join(self.log_dir, "tracker.log"))
        # new ports for every run, so a port still closing from the last run never clashes
        self._next_port = FIRST_PEER_PORT + (index % 40) * 10
        self.ports = {}
        self.procs = {}
        self.marks = {}               # name -> time.time(), e.g. when a peer was killed

    # ---- peers
    def start_peer(self, peer_id, seed=False, upload_rate=0, bad_rate=None, fresh=True):
        """Start (or restart, on the same port) a peer. A downloader's old
        folder is deleted first unless fresh=False."""
        if peer_id not in self.ports:
            self.ports[peer_id] = self._next_port
            self._next_port += 1
        if fresh and not seed and bad_rate is None:
            shutil.rmtree(os.path.join(self.session.data_dir, peer_id), ignore_errors=True)
        cmd = [sys.executable, "-u", PEER_SCRIPT, "--id", peer_id,
               "--port", str(self.ports[peer_id]),
               "--tracker-port", str(self.session.tracker.port),
               "--data-dir", self.session.data_dir, "--log-dir", self.log_dir,
               "--upload-rate", str(upload_rate)]
        if seed:
            cmd.append("--seed")
        if bad_rate is not None:
            cmd += ["--bad-rate", str(bad_rate)]
        env = dict(os.environ, TRACKER_HOST="127.0.0.1",
                   TRACKER_PORT=str(self.session.tracker.port))
        out = open(os.path.join(self.log_dir, f"{peer_id}.out"), "a", encoding="utf-8")
        self.procs[peer_id] = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=out,
                                               stderr=subprocess.STDOUT)
        out.close()                   # the child keeps its own handle
        return self.ports[peer_id]

    def kill(self, peer_id):
        """Hard stop, like a crash or a pulled cable: no goodbye to anyone."""
        p = self.procs.get(peer_id)
        if p is not None and p.poll() is None:
            p.kill()
            p.wait(10)
        self.marks[f"killed_{peer_id}"] = time.time()

    def stop(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
        for p in self.procs.values():
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                pass

    # ---- waiting
    def events(self, peer_id):
        return read_events(os.path.join(self.log_dir, f"{peer_id}.csv"))

    def _check_alive(self, peer_id):
        p = self.procs[peer_id]
        if p.poll() is not None:
            raise RuntimeError(f"{peer_id} exited with code {p.returncode}; "
                               f"see {os.path.join(self.log_dir, peer_id + '.out')}")

    def wait_registered(self, peer_ids, timeout=60):
        """Wait until the tracker lists every peer (with its chunks, for seeders)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            for pid in peer_ids:
                self._check_alive(pid)
            if all(self.session.tracker.peer(pid) for pid in peer_ids):
                return
            time.sleep(0.2)
        raise RuntimeError(f"timed out waiting for {peer_ids} to register")

    def chunks_received(self, peer_id):
        return sum(1 for e in self.events(peer_id) if e["type"] == "CHUNK_RECEIVED")

    def wait_progress(self, peer_id, n, timeout=DEFAULT_TIMEOUT):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self._check_alive(peer_id)
            if self.chunks_received(peer_id) >= n:
                return
            time.sleep(0.1)
        raise RuntimeError(f"{peer_id} did not reach {n} chunks within {timeout} s")

    def wait_finished(self, peer_id, timeout=DEFAULT_TIMEOUT):
        """Wait for DOWNLOAD_COMPLETE / DOWNLOAD_FAILED and return the summary.
        On a timeout, the summary has ok=False and fail_reason set."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            evs = self.events(peer_id)
            if any(e["type"] in ("DOWNLOAD_COMPLETE", "DOWNLOAD_FAILED") for e in evs):
                return summarize_download(evs)
            self._check_alive(peer_id)
            time.sleep(0.2)
        s = summarize_download(self.events(peer_id)) or {}
        s.update(ok=False, fail_reason=f"experiment timeout after {timeout} s")
        return s

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stop()
        return False


# ------------------------------------------------------------------- shared CLI
def add_common_args(ap, repeats=DEFAULT_REPEATS):
    ap.add_argument("--repeats", type=int, default=repeats,
                    help=f"runs per configuration (default {repeats})")
    ap.add_argument("--upload-rate", type=float, default=DEFAULT_UPLOAD_RATE,
                    help=f"upload limit per peer in MiB/s (default {DEFAULT_UPLOAD_RATE}; 0 = none)")
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT,
                    help=f"seconds one download may take (default {DEFAULT_TIMEOUT})")
    ap.add_argument("--analyze", metavar="FOLDER",
                    help="instead of running, summarise real logs copied from the laptops")


def run_row(experiment, config, repeat, summary, **extra):
    """One runs.csv row: the configuration first, then the download metrics."""
    row = {"experiment": experiment, "config": config, "repeat": repeat}
    row.update(extra)
    row.update({k: v for k, v in summary.items() if k not in ("start_ts", "end_ts")})
    return row


def print_run(row, note=""):
    status = "OK  " if row.get("ok") else "FAIL"
    speed = (f"{row['seconds']} s, {row['throughput_mib_s']} MiB/s" if row.get("ok")
             else row.get("fail_reason"))
    print(f"  {status} {row['config']:<14} repeat {row['repeat']}: {speed}"
          f"{', ' + note if note else ''}")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "analyze":
        analyze_real_logs(sys.argv[2])
    else:
        sys.exit("usage: python -m experiments.lab analyze <folder with CSV logs>")
