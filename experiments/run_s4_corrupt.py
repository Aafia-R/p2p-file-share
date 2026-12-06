"""experiments/run_s4_corrupt.py  -  S4: corrupted chunk handling

Question: does SHA-256 verification catch every corrupted chunk, does the
downloader get a good copy elsewhere, and what does that cost?

Every run has 1 good seeder (peer1), a second source and 1 downloader (peer3):

  baseline   a second GOOD seeder (peer2). The reference time.
  bad20      tests/bad_peer.py (bad_peer) corrupting 20% of its chunks (one flipped bit)
  bad50      the bad peer corrupting 50% (change with --rates)

The bad peer chooses its corrupted chunks with random seed 42, so the script
knows exactly which chunks are bad and checks that every rejected chunk was
one of them and that the final file hash is correct (no bad chunk accepted).

--bad-only adds one extra run per rate with ONLY the bad peer as a source.
The corrupted chunks can then never be verified, so the download ends with
DOWNLOAD_FAILED after NO_PROGRESS_TIMEOUT (120 s). It shows that the system
fails safely instead of accepting bad data or retrying forever.

    python -m experiments.run_s4_corrupt                     (5 repeats, about 4 minutes)
    python -m experiments.run_s4_corrupt --repeats 1 --rates 0.2
    python -m experiments.run_s4_corrupt --repeats 1 --bad-only
    python -m experiments.run_s4_corrupt --analyze <folder with real logs>
"""

import argparse
import json
import random

from common.settings import NUM_CHUNKS
from experiments import lab

NAME = "s4_corrupt"
BAD_SEED = 42                       # same default as tests/bad_peer.py


def corrupt_set(rate):
    """The chunks tests/bad_peer.py corrupts, chosen exactly as it does."""
    return set(random.Random(BAD_SEED).sample(range(NUM_CHUNKS), int(NUM_CHUNKS * rate)))


def label(rate):
    return f"bad{round(rate * 100)}"


BAD = "bad_peer"                    # same default id as tests/bad_peer.py


def check_bad_chunks(run, rate, downloader):
    """Which chunks were rejected, and were they all really corrupted ones?"""
    bad = corrupt_set(rate)
    events = run.events(downloader)
    rejected = {e["d"]["chunk"] for e in events
                if e["type"] == "CHUNK_FAILED" and e["d"].get("reason") == "hash_mismatch"}
    from_bad = {e["d"]["chunk"] for e in events
                if e["type"] == "CHUNK_RECEIVED" and e["d"].get("from") == BAD}
    return {
        "corrupt_rate": rate,
        "corrupted_by_bad_peer": len(bad),
        "distinct_chunks_rejected": len(rejected),
        "rejected_all_really_corrupt": rejected <= bad,
        "bad_chunks_accepted": len(from_bad & bad),       # must be 0
        "clean_chunks_from_bad_peer": len(from_bad - bad),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    lab.add_common_args(ap)
    ap.add_argument("--rates", type=float, nargs="+", default=[0.2, 0.5],
                    help="corruption rates of the bad peer (default 0.2 0.5)")
    ap.add_argument("--bad-only", action="store_true",
                    help="also run once per rate with only the bad peer (each takes over 2 minutes)")
    args = ap.parse_args()
    if args.analyze:
        lab.analyze_real_logs(args.analyze)
        return
    for r in args.rates:
        if not 0 < r <= 1:
            ap.error("--rates must be between 0 and 1")

    configs = [("baseline", None)] + [(label(r), r) for r in args.rates]
    rows = []
    with lab.Session(NAME, vars(args)) as session:
        for repeat in range(1, args.repeats + 1):
            print(f"repeat {repeat}/{args.repeats}")
            for config, rate in configs:
                with session.run(config, repeat) as run:
                    run.start_peer("peer1", seed=True, upload_rate=args.upload_rate)
                    if rate is None:
                        run.start_peer("peer2", seed=True, upload_rate=args.upload_rate)
                        run.wait_registered(["peer1", "peer2"])
                    else:
                        run.start_peer(BAD, upload_rate=args.upload_rate, bad_rate=rate)
                        run.wait_registered(["peer1", BAD])
                    run.start_peer("peer3", upload_rate=args.upload_rate)
                    summary = run.wait_finished("peer3", args.timeout)
                    extra = (check_bad_chunks(run, rate, "peer3") if rate
                             else {"corrupt_rate": 0.0})
                row = lab.run_row(NAME, config, repeat, summary, downloader="peer3", **extra)
                rows.append(row)
                lab.print_run(row, f"hash failures {row['hash_failures']}" if rate else "")

        if args.bad_only:
            print("bad peer as the ONLY source (expected: DOWNLOAD_FAILED after 120 s)")
            for rate in args.rates:
                with session.run(f"{label(rate)}_only", 1) as run:
                    run.start_peer(BAD, upload_rate=args.upload_rate, bad_rate=rate)
                    run.wait_registered([BAD])
                    run.start_peer("peer2", upload_rate=args.upload_rate)
                    summary = run.wait_finished("peer2", 120 + args.timeout)
                    extra = check_bad_chunks(run, rate, "peer2")
                row = lab.run_row(NAME, f"{label(rate)}_only", 1, summary, downloader="peer2", **extra)
                row["chunks_saved"] = row["chunks_received"]
                rows.append(row)
                print(f"  {'OK  ' if not row['ok'] else 'FAIL'} {row['config']:<14} "
                      f"failed safely: {row['fail_reason']}; {row['chunks_received']} clean "
                      f"chunks kept, {row['bad_chunks_accepted']} bad accepted")

        summary = lab.aggregate([r for r in rows if not r["config"].endswith("_only")],
                                "config", ["seconds", "throughput_mib_s", "hash_failures"])
        base = next((s["seconds_mean"] for s in summary if s["config"] == "baseline"), None)
        for s in summary:
            if base and s["seconds_mean"]:
                s["extra_time_vs_baseline_s"] = round(s["seconds_mean"] - base, 3)
        session.save(rows, summary)

    print("\nconfig     mean time (s)  hash failures  extra time (s)")
    for s in summary:
        print(f"  {s['config']:<9} {s['seconds_mean']!s:>12}  {s['hash_failures_mean']!s:>13}"
              f"  {s.get('extra_time_vs_baseline_s', '-')!s:>14}")
    unsafe = [r for r in rows if r.get("bad_chunks_accepted")]
    print("\nno corrupted chunk was ever accepted" if not unsafe
          else f"\nWARNING: corrupted chunks accepted in {len(unsafe)} run(s): "
               f"{json.dumps([r['config'] for r in unsafe])}")


if __name__ == "__main__":
    main()
