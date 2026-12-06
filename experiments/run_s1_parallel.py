"""experiments/run_s1_parallel.py  -  S1: parallel downloading

Question: how much faster is a download when more peers send chunks at the
same time?

Setup per run: k seeders peer1..peerk (k = 1, 2, 3, 4) and 1 downloader,
the next peer number (peer2 ... peer5). Every peer's
upload is limited to --upload-rate MiB/s (default 4), so one source alone is
the bottleneck. BASELINE = 1 source (an ordinary client-server download).
Ideal result: k sources -> k times faster. The measured speedup shows how
close the system gets and what it costs (connections, HAVE polling, hashing).

Configurations are interleaved (1,2,3,4, 1,2,3,4, ...) so a slow moment on the
laptop does not hit only one configuration.

    python -m experiments.run_s1_parallel                    (5 repeats, about 4 minutes)
    python -m experiments.run_s1_parallel --repeats 1 --sources 1 2
    python -m experiments.run_s1_parallel --analyze <folder with real logs>
"""

import argparse

from experiments import lab

NAME = "s1_parallel"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    lab.add_common_args(ap)
    ap.add_argument("--sources", type=int, nargs="+", default=[1, 2, 3, 4],
                    help="numbers of seeders to test (default 1 2 3 4)")
    args = ap.parse_args()
    if args.analyze:
        lab.analyze_real_logs(args.analyze)
        return

    rows = []
    with lab.Session(NAME, vars(args)) as session:
        for repeat in range(1, args.repeats + 1):
            print(f"repeat {repeat}/{args.repeats}")
            for k in args.sources:
                with session.run(f"sources{k}", repeat) as run:
                    seeders = [f"peer{i}" for i in range(1, k + 1)]
                    downloader = f"peer{k + 1}"
                    for sid in seeders:
                        run.start_peer(sid, seed=True, upload_rate=args.upload_rate)
                    run.wait_registered(seeders)
                    run.start_peer(downloader, upload_rate=args.upload_rate)
                    summary = run.wait_finished(downloader, args.timeout)
                row = lab.run_row(NAME, f"{k} source(s)", repeat, summary, sources=k,
                                 downloader=downloader)
                rows.append(row)
                lab.print_run(row)

        summary = lab.aggregate(rows, "sources", ["seconds", "throughput_mib_s"])
        base = next((s["seconds_mean"] for s in summary if s["sources"] == 1), None)
        for s in summary:
            if base and s["seconds_mean"]:
                s["speedup_vs_1_source"] = round(base / s["seconds_mean"], 2)
                s["efficiency"] = round(base / s["seconds_mean"] / s["sources"], 2)
        session.save(rows, summary)

    print("\nsources  mean time (s)  throughput (MiB/s)  speedup")
    for s in summary:
        print(f"  {s['sources']:<6} {s['seconds_mean']!s:>12}  {s['throughput_mib_s_mean']!s:>18}"
              f"  {s.get('speedup_vs_1_source', '-')}")


if __name__ == "__main__":
    main()
