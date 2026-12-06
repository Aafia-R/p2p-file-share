"""experiments/run_s3_netem.py  -  S3: network conditions

Question: how do network delay and packet loss affect download time?

Conditions (from common/settings.py NETEM_DELAY_MS and NETEM_LOSS_PERCENT):
  baseline   no emulation
  delay50    50 ms netem delay       delay100   100 ms netem delay
  loss1      1% packet loss          loss5      5% packet loss
Every run: 2 seeders and 1 downloader, upload limited to --upload-rate MiB/s
per peer (as in S1/S2/S4), so the baseline equals the 2-source case there.

netem ("tc qdisc ... netem") only exists on Linux, so on Windows this script
starts ONE Docker container (image p2p-file-share, see README "Build the Docker
Image") with NET_ADMIN rights, mounts this repository at /app and runs itself
inside with --inside. The whole swarm runs on the container's loopback device,
where netem_on.sh adds the delay or loss. Results are written to
experiments/results/ on the host as usual.

On loopback netem acts on BOTH directions: 50 ms delay adds about 100 ms to
the round-trip time. The loopback MTU is set to 1500 bytes (like Ethernet)
inside the container, so TCP sends normal-sized packets.

    python -m experiments.run_s3_netem                       (5 repeats, about 15 minutes)
    python -m experiments.run_s3_netem --repeats 1 --conditions baseline delay50
    python -m experiments.run_s3_netem --analyze <folder with real logs>

Docker Desktop must be running. On a Linux machine, run as root with --inside.
"""

import argparse
import os
import shutil
import subprocess
import sys

from common.settings import NETEM_DELAY_MS, NETEM_LOSS_PERCENT
from experiments import lab

NAME = "s3_netem"
IMAGE = "p2p-file-share"
NETEM_ON = os.path.join(lab.ROOT, "experiments", "netem_on.sh")
NETEM_OFF = os.path.join(lab.ROOT, "experiments", "netem_off.sh")

CONDITIONS = {"baseline": (0, 0)}
CONDITIONS.update({f"delay{d}": (d, 0) for d in NETEM_DELAY_MS})
CONDITIONS.update({f"loss{p}": (0, p) for p in NETEM_LOSS_PERCENT})


def sh(*cmd):
    return subprocess.run(list(cmd), capture_output=True, text=True)


# ----------------------------------------------------------- host side (Docker)
def run_in_docker(argv):
    if shutil.which("docker") is None:
        sys.exit("docker not found. Install Docker Desktop, or run this on Linux as root with --inside.")
    info = sh("docker", "info", "--format", "{{.ServerVersion}}")
    if info.returncode != 0:
        sys.exit("Docker is not running. Start Docker Desktop and try again.")
    if sh("docker", "image", "inspect", IMAGE).returncode != 0:
        sys.exit(f"Docker image '{IMAGE}' not found. Build it from the project root:\n"
                 f"  docker build -f docker/Dockerfile -t {IMAGE} .")
    cmd = ["docker", "run", "--rm", "--cap-add", "NET_ADMIN",
           "--mount", f"type=bind,source={lab.ROOT},target=/app", "-w", "/app",
           "-e", "PYTHONUNBUFFERED=1", "-e", "PYTHONDONTWRITEBYTECODE=1",
           IMAGE, "python", "-m", "experiments.run_s3_netem", "--inside", *argv]
    print("starting the experiment inside Docker:\n  " + " ".join(cmd) + "\n")
    return subprocess.call(cmd)


# ------------------------------------------------- inside the Linux container
def check_linux():
    if not sys.platform.startswith("linux"):
        sys.exit("--inside needs Linux (tc netem). On Windows run without --inside.")
    if shutil.which("tc") is None:
        sys.exit("'tc' not found: install iproute2.")
    test = sh("sh", NETEM_ON, "0", "0", "lo")
    sh("sh", NETEM_OFF, "lo")
    if test.returncode != 0:
        sys.exit("could not use netem (needs root, and --cap-add NET_ADMIN in Docker):\n"
                 + test.stderr)
    if os.path.exists("/.dockerenv"):
        # only inside the throw-away container: Ethernet-sized packets on loopback
        sh("ip", "link", "set", "dev", "lo", "mtu", "1500")


def netem(delay, loss):
    if delay or loss:
        out = sh("sh", NETEM_ON, str(delay), str(loss), "lo")
        if out.returncode != 0:
            raise RuntimeError(f"netem_on.sh failed: {out.stderr}")
    else:
        sh("sh", NETEM_OFF, "lo")


def run_inside(args):
    check_linux()
    rows = []
    with lab.Session(NAME, vars(args), {"loopback_mtu": 1500 if os.path.exists("/.dockerenv") else None}) as session:
        try:
            for repeat in range(1, args.repeats + 1):
                print(f"repeat {repeat}/{args.repeats}")
                for name in args.conditions:
                    delay, loss = CONDITIONS[name]
                    with session.run(name, repeat) as run:
                        for sid in ("peer1", "peer2"):
                            run.start_peer(sid, seed=True, upload_rate=args.upload_rate)
                        run.wait_registered(["peer1", "peer2"])
                        netem(delay, loss)                    # whole download under the condition
                        try:
                            run.start_peer("peer3", upload_rate=args.upload_rate)
                            summary = run.wait_finished("peer3", args.timeout)
                        finally:
                            netem(0, 0)
                    row = lab.run_row(NAME, name, repeat, summary, condition=name,
                                      delay_ms=delay, loss_percent=loss)
                    rows.append(row)
                    lab.print_run(row, f"{row['other_failures']} failed requests")
        finally:
            netem(0, 0)

        summary = lab.aggregate(rows, "condition", ["seconds", "throughput_mib_s", "other_failures"])
        base = next((s["seconds_mean"] for s in summary if s["condition"] == "baseline"), None)
        for s in summary:
            s["delay_ms"], s["loss_percent"] = CONDITIONS[s["condition"]]
            if base and s["seconds_mean"]:
                s["slowdown_vs_baseline"] = round(s["seconds_mean"] / base, 2)
        session.save(rows, summary)

    print("\ncondition  mean time (s)  throughput (MiB/s)  slowdown")
    for s in summary:
        print(f"  {s['condition']:<9} {s['seconds_mean']!s:>12}  {s['throughput_mib_s_mean']!s:>18}"
              f"  {s.get('slowdown_vs_baseline', '-')}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    lab.add_common_args(ap)
    ap.set_defaults(timeout=600)
    ap.add_argument("--conditions", nargs="+", choices=list(CONDITIONS), default=list(CONDITIONS))
    ap.add_argument("--inside", action="store_true",
                    help="run directly (Linux, as root); used inside the Docker container")
    args = ap.parse_args()
    if args.analyze:
        lab.analyze_real_logs(args.analyze)
        return
    if args.inside:
        run_inside(args)
    else:
        sys.exit(run_in_docker(sys.argv[1:]))


if __name__ == "__main__":
    main()
