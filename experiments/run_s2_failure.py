"""experiments/run_s2_failure.py  -  S2: peer failure

Question: does a download survive a peer that stops in the middle, and how
long does recovery take?

Three scenarios, each with 1 downloader:

  baseline   2 seeders, nothing fails. The reference time.
  crash      2 seeders. When the downloader has --kill-at of the file
             (default half), seeder peer2 is killed (hard stop, like a crash
             or a pulled cable). peer1 must deliver the rest.
             Measured: extra time vs baseline, and how long until the
             downloader drops peer2 (PEER_DROPPED).
  outage     1 seeder only. At --kill-at it is killed, stays down for
             --outage seconds (default 20), then restarts on the same port.
             While it is down no source exists, so the download stalls.
             Measured: stall (kill -> next chunk) and recovery time
             (restart -> next chunk). Keep --outage well below 100 s:
             a download gives up after 120 s without progress.

    python -m experiments.run_s2_failure                     (5 repeats, about 5 minutes)
    python -m experiments.run_s2_failure --repeats 1 --outage 10
    python -m experiments.run_s2_failure --analyze <folder with real logs>
"""

import argparse
import time

from common.settings import NUM_CHUNKS
from experiments import lab

NAME = "s2_failure"
SCENARIOS = ("baseline", "crash", "outage")


def first_chunk_after(events, ts):
    return next((e["ts"] for e in events if e["type"] == "CHUNK_RECEIVED" and e["ts"] > ts), None)


def run_baseline(run, args):
    for sid in ("peer1", "peer2"):
        run.start_peer(sid, seed=True, upload_rate=args.upload_rate)
    run.wait_registered(["peer1", "peer2"])
    run.start_peer("peer3", upload_rate=args.upload_rate)
    return run.wait_finished("peer3", args.timeout), {"downloader": "peer3"}


def run_crash(run, args, kill_at):
    for sid in ("peer1", "peer2"):
        run.start_peer(sid, seed=True, upload_rate=args.upload_rate)
    run.wait_registered(["peer1", "peer2"])
    run.start_peer("peer3", upload_rate=args.upload_rate)
    run.wait_progress("peer3", kill_at, args.timeout)
    run.kill("peer2")
    killed = run.marks["killed_peer2"]
    summary = run.wait_finished("peer3", args.timeout)

    events = run.events("peer3")
    dropped = next((e["ts"] for e in events if e["type"] == "PEER_DROPPED"
                    and e["d"].get("peer") == "peer2" and e["ts"] >= killed), None)
    after = [e for e in events if e["type"] == "CHUNK_RECEIVED" and e["ts"] > killed]
    extra = {
        "downloader": "peer3",
        "chunks_before_kill": sum(1 for e in events
                                  if e["type"] == "CHUNK_RECEIVED" and e["ts"] <= killed),
        "detect_s": round(dropped - killed, 3) if dropped else None,
        "chunks_after_kill_from_peer1": sum(1 for e in after if e["d"].get("from") == "peer1"),
        "failed_requests_to_peer2": sum(1 for e in events if e["type"] == "CHUNK_FAILED"
                                        and e["d"].get("from") == "peer2" and e["ts"] >= killed),
        "kill_after_s": round(killed - summary["start_ts"], 3),    # for the timeline graph
    }
    return summary, extra


def run_outage(run, args, kill_at):
    run.start_peer("peer1", seed=True, upload_rate=args.upload_rate)
    run.wait_registered(["peer1"])
    run.start_peer("peer2", upload_rate=args.upload_rate)
    run.wait_progress("peer2", kill_at, args.timeout)
    run.kill("peer1")
    killed = run.marks["killed_peer1"]
    time.sleep(args.outage)
    run.start_peer("peer1", seed=True, upload_rate=args.upload_rate)   # same port as before
    restarted = time.time()
    summary = run.wait_finished("peer2", args.timeout)

    events = run.events("peer2")
    resumed = first_chunk_after(events, killed)
    extra = {
        "downloader": "peer2",
        "downloader": "peer3",
        "chunks_before_kill": sum(1 for e in events
                                  if e["type"] == "CHUNK_RECEIVED" and e["ts"] <= killed),
        "outage_s": args.outage,
        "stall_s": round(resumed - killed, 3) if resumed else None,
        "recovery_s": round(resumed - restarted, 3) if resumed else None,
        "kill_after_s": round(killed - summary["start_ts"], 3),    # for the timeline graph
        "restart_after_s": round(restarted - summary["start_ts"], 3),
    }
    return summary, extra


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    lab.add_common_args(ap)
    ap.add_argument("--scenarios", nargs="+", choices=SCENARIOS, default=list(SCENARIOS))
    ap.add_argument("--kill-at", type=float, default=0.5,
                    help="fraction of the file downloaded when the peer is stopped (default 0.5)")
    ap.add_argument("--outage", type=float, default=20,
                    help="seconds the only seeder stays down in 'outage' (default 20)")
    args = ap.parse_args()
    if args.analyze:
        lab.analyze_real_logs(args.analyze)
        return
    if args.outage >= 100:
        ap.error("--outage must stay below 100 s (downloads give up after 120 s without progress)")
    kill_at = max(1, int(NUM_CHUNKS * args.kill_at))

    rows = []
    with lab.Session(NAME, vars(args)) as session:
        for repeat in range(1, args.repeats + 1):
            print(f"repeat {repeat}/{args.repeats}")
            for scenario in args.scenarios:
                with session.run(scenario, repeat) as run:
                    if scenario == "baseline":
                        summary, extra = run_baseline(run, args)
                    elif scenario == "crash":
                        summary, extra = run_crash(run, args, kill_at)
                    else:
                        summary, extra = run_outage(run, args, kill_at)
                row = lab.run_row(NAME, scenario, repeat, summary, scenario=scenario, **extra)
                rows.append(row)
                note = ", ".join(f"{k} {v}" for k, v in extra.items()
                                 if k in ("detect_s", "stall_s", "recovery_s"))
                lab.print_run(row, note)

        metrics = ["seconds", "throughput_mib_s", "longest_gap_s",
                   "detect_s", "stall_s", "recovery_s"]
        summary = lab.aggregate(rows, "scenario", metrics)
        base = next((s["seconds_mean"] for s in summary if s["scenario"] == "baseline"), None)
        for s in summary:
            if base and s["seconds_mean"]:
                s["extra_time_vs_baseline_s"] = round(s["seconds_mean"] - base, 3)
        session.save(rows, summary)

    print("\nscenario   mean time (s)  longest stall (s)  detect (s)  recovery (s)")
    for s in summary:
        print(f"  {s['scenario']:<9} {s['seconds_mean']!s:>12}  {s['longest_gap_s_mean']!s:>17}"
              f"  {s['detect_s_mean']!s:>10}  {s['recovery_s_mean']!s:>12}")


if __name__ == "__main__":
    main()
