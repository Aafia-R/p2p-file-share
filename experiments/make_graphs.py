"""experiments/make_graphs.py

Turns the experiment results into PNG graphs for the report and slides.
Needs matplotlib (the only package outside the standard library, used only
here):  python -m pip install matplotlib

    python -m experiments.make_graphs                  (newest result of every experiment)
    python -m experiments.make_graphs experiments/results/s1_parallel/20261205-160000
    python -m experiments.make_graphs --compare OLD_FOLDER NEW_FOLDER [OLD_LABEL NEW_LABEL]
        (two runs of the same experiment side by side, e.g. before and after a
        protocol change; saved in NEW_FOLDER as <exp>_<old>_vs_<new>.png)

The graphs are saved next to that session's runs.csv / summary.csv:
    s1_download_time.png   mean download time per number of sources, with the ideal
    s2_timeline.png        chunks received over time: baseline, crash, outage
    s2_download_time.png   mean download time per failure scenario
    s3_download_time.png   mean download time per network condition
    s4_corruption.png      download time and hash failures per corruption rate
Error bars show the standard deviation over the repeats.
"""

import csv
import glob
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

try:
    import matplotlib
    matplotlib.use("Agg")                       # no window, just files
    import matplotlib.pyplot as plt
except ImportError:
    sys.exit("matplotlib is needed for the graphs: python -m pip install matplotlib")

from experiments import lab  # noqa: E402

# Colours: one series = one colour; several series = fixed order, never cycled.
SERIES = ["#257de0", "#f47230", "#00b894"]      # blue, orange, aqua
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e6e6e6"

plt.rcParams.update({
    "font.family": "sans-serif", "font.size": 10,
    "text.color": TEXT, "axes.labelcolor": TEXT, "axes.edgecolor": GRID,
    "xtick.color": TEXT_2, "ytick.color": TEXT_2,
    "axes.grid": True, "axes.grid.axis": "y", "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "figure.dpi": 150, "savefig.bbox": "tight",
})


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(value):
    return float(value) if value not in (None, "", "None") else None


def bars(ax, labels, means, stds, color=SERIES[0]):
    x = range(len(labels))
    ax.bar(x, [m or 0 for m in means], width=0.55, color=color, zorder=2,
           yerr=[s or 0 for s in stds], error_kw={"ecolor": TEXT_2, "elinewidth": 1, "capsize": 3})
    ax.set_xticks(list(x), labels)
    ax.set_axisbelow(True)


def save(fig, folder, name):
    path = os.path.join(folder, name)
    fig.savefig(path)
    plt.close(fig)
    print(f"  {os.path.relpath(path, ROOT)}")


def footnote(fig, summary_rows):
    runs = sorted({r.get("ok_runs") for r in summary_rows})
    fig.text(0.01, -0.07, f"Mean of {', '.join(runs)} successful run(s) per bar; "
             "error bars = standard deviation.", color=TEXT_2, fontsize=8)


# ------------------------------------------------------------------- per experiment
def s1(folder):
    summary = read_csv(os.path.join(folder, "summary.csv"))
    k = [int(r["sources"]) for r in summary]
    means = [num(r["seconds_mean"]) for r in summary]
    fig, ax = plt.subplots(figsize=(6, 3.6))
    bars(ax, [str(n) for n in k], means, [num(r["seconds_std"]) for r in summary])
    base = next((m for n, m in zip(k, means) if n == 1), None)
    if base:
        ax.plot(range(len(k)), [base / n for n in k], color=TEXT_2, linewidth=1.2,
                linestyle=(0, (4, 3)), marker="o", markersize=4, zorder=3,
                label="ideal (1 source time / k)")
        ax.legend(frameon=False, loc="upper right")
    ax.set_xlabel("number of sources (seeders)")
    ax.set_ylabel("download time (s)")
    ax.set_title("S1: download time vs. number of sources")
    footnote(fig, summary)
    save(fig, folder, "s1_download_time.png")


def s2(folder):
    summary = read_csv(os.path.join(folder, "summary.csv"))
    fig, ax = plt.subplots(figsize=(6, 3.6))
    bars(ax, [r["scenario"] for r in summary], [num(r["seconds_mean"]) for r in summary],
         [num(r["seconds_std"]) for r in summary])
    ax.set_ylabel("download time (s)")
    ax.set_title("S2: download time with a failing peer")
    footnote(fig, summary)
    save(fig, folder, "s2_download_time.png")

    # timeline of the first repeat of every scenario
    runs = {r["scenario"]: r for r in read_csv(os.path.join(folder, "runs.csv")) if r["repeat"] == "1"}
    fig, ax = plt.subplots(figsize=(7, 3.8))
    for i, scenario in enumerate(r["scenario"] for r in summary):
        downloader = runs.get(scenario, {}).get("downloader") or "dl"   # older results used "dl"
        events = lab.read_events(os.path.join(folder, "logs", f"{scenario}_r1", f"{downloader}.csv"))
        start = next((e["ts"] for e in events if e["type"] == "DOWNLOAD_START"), None)
        if start is None:
            continue
        times = [e["ts"] - start for e in events if e["type"] == "CHUNK_RECEIVED"]
        color = SERIES[i % len(SERIES)]
        ax.step([0] + times, range(len(times) + 1), where="post", color=color,
                linewidth=2, label=scenario)
        run = runs.get(scenario, {})
        for key, text in (("kill_after_s", f"{scenario}: peer killed"),
                          ("restart_after_s", f"{scenario}: seeder restarted")):
            t = num(run.get(key))
            if t is not None:
                ax.axvline(t, color=color, linewidth=1, linestyle=(0, (2, 2)))
                ax.annotate(text, (t, 8), xytext=(3, 0), textcoords="offset points",
                            rotation=90, va="bottom", color=TEXT_2, fontsize=8)
    ax.set_xlabel("seconds since the download started")
    ax.set_ylabel("chunks received")
    ax.set_ylim(0, 270)
    ax.legend(frameon=False, loc="lower right")
    ax.set_title("S2: download progress when a peer fails (repeat 1)")
    save(fig, folder, "s2_timeline.png")


def s3(folder):
    summary = read_csv(os.path.join(folder, "summary.csv"))
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    bars(ax, [r["condition"] for r in summary], [num(r["seconds_mean"]) for r in summary],
         [num(r["seconds_std"]) for r in summary])
    ax.set_ylabel("download time (s)")
    ax.set_title("S3: download time under network conditions (netem)")
    footnote(fig, summary)
    save(fig, folder, "s3_download_time.png")


def s4(folder):
    summary = read_csv(os.path.join(folder, "summary.csv"))
    labels = [r["config"] for r in summary]
    fig, (left, right) = plt.subplots(1, 2, figsize=(8, 3.6))
    bars(left, labels, [num(r["seconds_mean"]) for r in summary],
         [num(r["seconds_std"]) for r in summary])
    left.set_ylabel("download time (s)")
    left.set_title("S4: download time")
    bars(right, labels, [num(r["hash_failures_mean"]) for r in summary],
         [num(r["hash_failures_std"]) for r in summary])
    right.set_ylabel("chunks rejected (SHA-256 mismatch)")
    right.set_title("S4: corrupted chunks detected")
    footnote(fig, summary)
    fig.tight_layout()
    save(fig, folder, "s4_corruption.png")


GRAPHS = {"s1_parallel": s1, "s2_failure": s2, "s3_netem": s3, "s4_corrupt": s4}
KEY = {"s1_parallel": "sources", "s2_failure": "scenario", "s3_netem": "condition",
       "s4_corrupt": "config"}


def compare(old, new, labels=("before", "after")):
    """Mean download time of two sessions of the SAME experiment side by side,
    e.g. before and after a protocol change. Saved in the newer folder."""
    name = os.path.basename(os.path.dirname(new))
    key = KEY[name]
    a = {r[key]: r for r in read_csv(os.path.join(old, "summary.csv"))}
    b = {r[key]: r for r in read_csv(os.path.join(new, "summary.csv"))}
    configs = [k for k in b if k in a]
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    width = 0.38
    for i, (rows, label) in enumerate(((a, labels[0]), (b, labels[1]))):
        xs = [j + (i - 0.5) * width for j in range(len(configs))]
        ax.bar(xs, [num(rows[c]["seconds_mean"]) or 0 for c in configs], width=width - 0.03,
               color=SERIES[i], label=label, zorder=2,
               yerr=[num(rows[c]["seconds_std"]) or 0 for c in configs],
               error_kw={"ecolor": TEXT_2, "elinewidth": 1, "capsize": 3})
    ax.set_xticks(range(len(configs)), configs)
    ax.set_axisbelow(True)
    ax.set_ylabel("download time (s)")
    ax.legend(frameon=False)
    ax.set_title(f"{name.split('_')[0].upper()}: {labels[0]} vs. {labels[1]}")
    save(fig, new, f"{name.split('_')[0]}_{labels[0]}_vs_{labels[1]}.png".replace(" ", "_"))


def newest_sessions():
    found = []
    for name in GRAPHS:
        sessions = sorted(glob.glob(os.path.join(lab.RESULTS_DIR, name, "*", "summary.csv")))
        if sessions:
            found.append(os.path.dirname(sessions[-1]))
    return found


def main():
    if sys.argv[1:2] == ["--compare"]:
        if len(sys.argv) not in (4, 6):
            sys.exit("usage: python -m experiments.make_graphs --compare OLD_FOLDER NEW_FOLDER "
                     "[OLD_LABEL NEW_LABEL]")
        old, new = (os.path.abspath(f) for f in sys.argv[2:4])
        labels = tuple(sys.argv[4:6]) or ("before", "after")
        if os.path.basename(os.path.dirname(old)) != os.path.basename(os.path.dirname(new)):
            sys.exit("both folders must be results of the same experiment")
        compare(old, new, labels)
        return
    folders = sys.argv[1:] or newest_sessions()
    if not folders:
        sys.exit("no results yet: run the experiments first (python -m experiments.run_s1_parallel ...)")
    for folder in folders:
        folder = os.path.abspath(folder)
        name = os.path.basename(os.path.dirname(folder))
        if name not in GRAPHS or not os.path.isfile(os.path.join(folder, "summary.csv")):
            print(f"skipped {folder}: not an experiment results folder")
            continue
        print(f"{name}:")
        GRAPHS[name](folder)


if __name__ == "__main__":
    main()
