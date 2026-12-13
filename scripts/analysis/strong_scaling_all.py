"""Strong scaling of all implementations in one table and one figure.

Run from the repository root:
  python scripts/analysis/strong_scaling_all.py
  python scripts/analysis/strong_scaling_all.py --out results/final/strong_scaling

It never reruns anything: it only reads the timing CSVs already saved.

What it does
  1. Reads every timing row of the full dataset (6,990,280 reviews) from
     results/final/<approach>/timings/job*/*.csv, plus any files given with --extra.
     Skipped on purpose: old/, extra/, reports/, sample/, weak/ and profiles/ folders.
  2. Keeps, for each (version, workers), the LATEST Slurm job, so a newer
     rerun replaces an older one. Runs with fewer than --reps repetitions are flagged.
  3. Takes T_seq from the sequential version (median of its repetitions) and computes,
     for each version and worker count n:
       speedup        S(n) = T_seq / T(n)             (against the sequential run)
       speedup_own_T1 S_own(n) = T(1) / T(n)          (T(1): the same version, one worker)
       overhead_s     T(1) - T_seq                     (one-worker overhead of the version)
       efficiency     E(n) = S(n) / n
       serial fraction  s(n) = (1/S - 1/n) / (1 - 1/n)       (Karp-Flatt, measured)
     and the Amdahl ceiling  S_max(n) = 1 / (s + (1 - s)/n)  with s taken from the
     sequential run itself: s = (to_table + write) / T(1), the part no worker can split.
  4. Writes strong_scaling_all_table.csv, strong_scaling_all_overheads.csv and
     strong_scaling_all.png. A version without results appears
     as "pending" and fills in by itself the next time the script runs.
"""
import argparse
import glob
from pathlib import Path

import matplotlib
import matplotlib.ticker
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

FULL = 6_990_280
VERSIONS = ["processes", "dask", "polars", "polars_processes"]
STYLE = {                                             # fixed colour + marker per version
    "processes": ("#257de0", "o", "Processes"),
    "dask": ("#f47230", "s", "Dask"),
    "polars": ("#00b894", "^", "Polars threads"),
    "polars_processes": ("#8e44ad", "D", "Polars processes"),
}
SKIP = ("/old/", "/extra/", "/reports/", "/daytime_runs/", "/sample/", "/weak/", "/profile/", "/profiles/")
DEFAULT_EXTRA = []


def load(root, extra):
    files = [f for f in glob.glob(f"{root}/**/timings/job*/*.csv", recursive=True)
             if not any(s in f.replace("\\", "/") for s in SKIP)]
    for pattern in extra:
        files += glob.glob(pattern)
    frames = []
    for f in files:
        try:
            df = pd.read_csv(f)
        except Exception:
            continue
        if {"version", "workers", "n_reviews", "elapsed_s"} <= set(df.columns):
            df["source"] = Path(f).as_posix()
            frames.append(df)
    if not frames:
        raise SystemExit("No timing CSVs found. Run from the repository root.")
    df = pd.concat(frames, ignore_index=True)
    df = df[df["n_reviews"] == FULL].copy()
    df["slurm_job_id"] = pd.to_numeric(df["slurm_job_id"], errors="coerce")
    # One Slurm job folder holds all repetitions of a configuration (each repetition is an
    # array task with its own id), so the folder name is the key. Files outside job folders
    # (the Dask series) form one set.
    df["jobkey"] = pd.to_numeric(df["source"].str.extract(r"/job(\d+)/")[0], errors="coerce").fillna(0)
    return df


def latest_job(df):
    """Per (version, workers) keep only the newest Slurm job."""
    newest = df.groupby(["version", "workers"])["jobkey"].transform("max")
    return df[df["jobkey"] == newest]


def summarise(df, reps):
    seq = df[(df["version"] == "sequential") & (df["workers"] == 1)]
    if seq.empty:
        raise SystemExit("No sequential baseline found.")
    t1 = seq["elapsed_s"].median()
    baseline_job = int(seq["jobkey"].iloc[0]) or int(seq["slurm_job_id"].iloc[0])
    serial = (seq["table_s"] + seq["write_s"]).median()
    s_prof = serial / t1
    own_t1 = {v: g["elapsed_s"].median()
              for v, g in df[df["version"].isin(VERSIONS) & (df["workers"] == 1)].groupby("version")}
    rows = []
    for (version, n), g in df[df["version"].isin(VERSIONS)].groupby(["version", "workers"]):
        t = g["elapsed_s"].median()
        speed = t1 / t
        rows.append(dict(
            version=version, workers=int(n), runs=len(g), median_s=t,
            min_s=g["elapsed_s"].min(), max_s=g["elapsed_s"].max(),
            speedup=speed, efficiency=speed / n, baseline_s=t1, baseline_job=baseline_job,
            own_T1_s=own_t1.get(version, np.nan), overhead_s=own_t1.get(version, np.nan) - t1,
            speedup_own_T1=own_t1.get(version, np.nan) / t,
            serial_fraction=(1 / speed - 1 / n) / (1 - 1 / n) if n > 1 else np.nan,
            amdahl_ceiling=1 / (s_prof + (1 - s_prof) / n),
            complete=len(g) >= reps, job=int(g["jobkey"].iloc[0]) or int(g["slurm_job_id"].iloc[0]),
            node_load_median=g["node_load"].median() if "node_load" in g else np.nan))
    table = pd.DataFrame(rows).sort_values(["version", "workers"])
    stages = [c for c in ("startup_s", "compute_s", "merge_s", "table_s", "write_s", "idle_s") if c in df]
    over = (df[df["version"].isin(["sequential"] + VERSIONS)]
            .groupby(["version", "workers"])[["elapsed_s"] + stages].median().reset_index())
    return t1, s_prof, table, over


def plot(table, t1, s_prof, out):
    fig, (ax_t, ax_s, ax_e) = plt.subplots(1, 3, figsize=(16, 4.9), layout="constrained")
    workers = [1, 2, 4, 8, 16, 32]
    grid = np.array([1, 2, 4, 8, 16, 32])
    ax_t.axhline(t1, color="#6b6b6b", ls="--", lw=1.2)
    ax_t.text(1.05, t1 * 1.04, f"sequential run T_seq = {t1:,.0f} s", color="#4a4a4a", fontsize=9)
    ax_t.plot(grid, t1 / grid, color="#9c9c9c", lw=1, ls=":")
    ax_s.plot(grid, grid, color="#9c9c9c", lw=1, ls=":", label="ideal")
    ax_s.plot(grid, 1 / (s_prof + (1 - s_prof) / grid), color="#4a4a4a", lw=1.4, ls="--",
              label=f"Amdahl ceiling (s = {s_prof:.2%})")
    ax_e.axhline(1, color="#9c9c9c", lw=1, ls=":")
    pending = []
    for v in VERSIONS:
        color, marker, name = STYLE[v]
        g = table[table["version"] == v].sort_values("workers")
        if g.empty:
            pending.append(name)
            continue
        label = name if g["complete"].all() else f"{name} (some points < 5 runs)"
        ax_t.errorbar(g["workers"], g["median_s"], marker=marker, color=color, lw=2, ms=7, capsize=3,
                      yerr=[g["median_s"] - g["min_s"], g["max_s"] - g["median_s"]], label=label)
        ax_s.plot(g["workers"], g["speedup"], marker=marker, color=color, lw=2, ms=7, label=label)
        ax_e.plot(g["workers"], g["efficiency"], marker=marker, color=color, lw=2, ms=7, label=label)
        last = g.iloc[-1]                                  # direct label at the last point
        label_offset = {"processes": (6, -17), "dask": (6, -3),
                        "polars": (6, -3), "polars_processes": (6, 9)}[v]
        ax_s.annotate(f"{last['speedup']:.1f}", (last["workers"], last["speedup"]),
                      textcoords="offset points", xytext=label_offset, fontsize=9, color=color)
    for ax in (ax_t, ax_s):
        ax.set_xscale("log", base=2)
        ax.set_yscale("log", base=2)
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
    ax_e.set_xscale("log", base=2)
    for ax, ylab in ((ax_t, "Time (s), median and min-max of 5 runs"),
                     (ax_s, "Speedup  S = T_seq / T(n)"), (ax_e, "Efficiency  E = S / n")):
        ax.set_xticks(workers)
        ax.set_xticklabels([str(w) for w in workers])
        ax.set_xlabel("Workers n (Polars threads; otherwise processes)", fontsize=9)
        ax.set_ylabel(ylab)
        ax.grid(alpha=0.25)
        for s in ("top", "right"):
            ax.spines[s].set_visible(False)
    ax_t.set_title("Time", loc="left", fontsize=11)
    ax_s.set_title("Speedup against the sequential run", loc="left", fontsize=11)
    ax_e.set_title("Efficiency", loc="left", fontsize=11)
    ax_e.set_ylim(0, 1.15)
    ax_e.set_yticks([0, .25, .5, .75, 1.0])
    ax_e.set_yticklabels(["0 %", "25 %", "50 %", "75 %", "100 %"])
    ax_s.legend(loc="upper left", frameon=False, fontsize=9)
    if pending:
        ax_s.text(0.98, 0.04, "No strong-scaling results yet: " + ", ".join(pending),
                  transform=ax_s.transAxes, ha="right", fontsize=9, color="#4a4a4a")
    fig.suptitle(f"Strong scaling, {FULL:,} reviews, speedup against the sequential run", x=0.01, ha="left")
    fig.savefig(out, dpi=170)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", default="results/final")
    ap.add_argument("--extra", nargs="*", default=DEFAULT_EXTRA, help="extra CSV files or globs")
    ap.add_argument("--out", default="results/final/strong_scaling")
    ap.add_argument("--reps", type=int, default=5)
    a = ap.parse_args()

    df = latest_job(load(a.root, a.extra))
    t1, s_prof, table, over = summarise(df, a.reps)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    table.round(4).to_csv(out / "strong_scaling_all_table.csv", index=False)
    over.round(3).to_csv(out / "strong_scaling_all_overheads.csv", index=False)
    plot(table, t1, s_prof, out / "strong_scaling_all.png")

    baseline_job = int(table["baseline_job"].iloc[0])
    print(f"T_seq (sequential job {baseline_job}) = {t1:,.1f} s;  serial part (table + write) = {s_prof:.2%}")
    show = table[["version", "workers", "runs", "median_s", "speedup", "speedup_own_T1", "overhead_s", "efficiency", "serial_fraction", "amdahl_ceiling"]]
    print(show.to_string(index=False, float_format=lambda x: f"{x:,.3f}"))
    missing = [v for v in VERSIONS if v not in set(table["version"])]
    if missing:
        print("PENDING (no results found):", ", ".join(missing))
    short = table[~table["complete"]]
    if not short.empty:
        print("WARNING, fewer than", a.reps, "runs:", ", ".join(f"{r.version} w{r.workers} ({r.runs})" for r in short.itertuples()))
    print("Written to", out)


if __name__ == "__main__":
    main()
