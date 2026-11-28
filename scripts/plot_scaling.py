"""Scaling plot for the Yelp sentiment project (Lecture 16 recipe).

Reads results/pilot/processes.csv (one row per pool run) and results/pilot/sequential.csv and draws four panels:
  time        : median pool time (min-max as error bars) vs workers, with the ideal T1 / n
  speedup     : S(n) = T1 / Tn vs workers, with the ideal line S = n
  efficiency  : E(n) = S(n) / n
  per core    : speedup against physical cores, with the ideal S = cores and Amdahl's law

Baseline T1 = the same program with ONE worker (median of the pool runs with workers = 1).
While there are no 1-worker pool runs, it falls back to the sequential program on the same node
(the plot says so in its title) and skips the per-core analysis.

Workers are Slurm CPUs, and on our nodes 2 CPUs are the 2 hardware threads of one core. Two workers
on one core share it and run at about half speed each (Lecture 15), so Amdahl's law cannot be applied
to the number of workers: it is applied to physical cores, with the pool of 2 workers (one full
core, both hardware threads busy) as the baseline of that panel.
Serial fraction from each measurement: e = (1/S - 1/c) / (1 - 1/c), with c the number of cores.
If e stays flat, Amdahl explains the plot; if it grows with c, something else is in the way.

Usage (from the repo folder):
  python scripts/plot_scaling.py
  python scripts/plot_scaling.py --seq results/pilot/sequential.csv --proc results/pilot/processes.csv \
         --out results/scaling_plot.png --table results/scaling_table.csv
"""
import argparse
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--seq", default="results/pilot/sequential.csv")
ap.add_argument("--proc", default="results/pilot/processes.csv")
ap.add_argument("--out", default="results/scaling_plot.png")
ap.add_argument("--table", default="results/scaling_table.csv")
ap.add_argument("--cpus-per-core", type=int, default=2, help="hardware threads per core")
args = ap.parse_args()
cpc = args.cpus_per_core

proc = pd.read_csv(args.proc)
seq = pd.read_csv(args.seq)

g = proc.groupby("workers")["elapsed_s"].agg(["median", "min", "max", "count"]).reset_index()

# Baseline T1: the same program with one worker; otherwise the sequential runs on the same node.
fallback = not (g["workers"] == 1).any()
if not fallback:
    t1 = float(g.loc[g["workers"] == 1, "median"].iloc[0])
    base = f"baseline: pool with 1 worker ({int(g.loc[g['workers'] == 1, 'count'].iloc[0])} runs)"
else:
    same_node = seq[seq["node"].isin(set(proc["node"]))]
    seq_used = same_node if len(same_node) else seq
    t1 = float(seq_used["elapsed_s"].median())
    base = f"baseline: sequential program ({len(seq_used)} runs); no 1-worker pool runs yet"

g["speedup"] = t1 / g["median"]
g["speedup_lo"] = t1 / g["max"]
g["speedup_hi"] = t1 / g["min"]
g["efficiency"] = g["speedup"] / g["workers"]
n = g["workers"].to_numpy(float)
grid = np.linspace(1, n.max() * 1.05, 300)

# Per-core analysis: baseline = the pool whose workers fill exactly one core.
g["cores"] = np.where(g["workers"] >= cpc, g["workers"] / cpc, np.nan)
core_base = g.loc[g["workers"] == cpc, "median"]
have_core = (not fallback) and len(core_base) > 0
g["speedup_core"] = np.nan
g["serial_fraction_e_core"] = np.nan
s = limit = None
if have_core:
    tc1 = float(core_base.iloc[0])
    ok = g["workers"] >= cpc
    g.loc[ok, "speedup_core"] = tc1 / g.loc[ok, "median"]
    c = g["cores"].to_numpy(float)
    sc = g["speedup_core"].to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        e = np.where(c > 1, (1 / sc - 1 / c) / (1 - 1 / c), np.nan)
    g["serial_fraction_e_core"] = e
    e_used = g.loc[g["cores"] > 1, "serial_fraction_e_core"].clip(lower=0)
    s = float(e_used.median()) if len(e_used) else 0.0
    limit = 1 / s if s > 0 else float("inf")

fig, ax = plt.subplots(2, 2, figsize=(11.5, 8.4))
ax = ax.ravel()

ax[0].errorbar(n, g["median"], yerr=[g["median"] - g["min"], g["max"] - g["median"]],
               fmt="o-", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max)")
ax[0].plot(grid, t1 / grid, "--", color="gray", label="Ideal  T1 / n")
ax[0].set(xlabel="Number of workers n (Slurm CPUs)", ylabel="Time (s)", title="Time")
ax[0].set_xscale("log", base=2); ax[0].set_yscale("log"); ax[0].set_xticks(n)
ax[0].get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
ax[0].legend(fontsize=8.5); ax[0].grid(alpha=.3, which="both")

ax[1].plot(grid, grid, "--", color="gray", label="Ideal  S = n")
ax[1].errorbar(n, g["speedup"], yerr=[g["speedup"] - g["speedup_lo"], g["speedup_hi"] - g["speedup"]],
               fmt="o", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max)")
ax[1].set(xlabel="Number of workers n (Slurm CPUs)", ylabel="Speedup  S(n) = T1 / Tn", title="Speedup")
ax[1].set_xticks(n); ax[1].legend(fontsize=8.5, loc="upper left"); ax[1].grid(alpha=.3)

ax[2].plot(n, g["efficiency"], "o-", color="tab:green", ms=7)
ax[2].axhline(1, ls="--", color="gray")
for x, y in zip(n, g["efficiency"]):
    ax[2].annotate(f"{y:.0%}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9)
ax[2].set(xlabel="Number of workers n (Slurm CPUs)", ylabel="Efficiency  E(n) = S(n) / n",
          ylim=(0, 1.15), title="Efficiency")
ax[2].set_xticks(n); ax[2].grid(alpha=.3)

if have_core:
    cc = g.loc[g["cores"].notna(), "cores"].to_numpy(float)
    cgrid = np.linspace(1, cc.max() * 1.05, 300)
    sub = g[g["cores"].notna()]
    tc1 = float(core_base.iloc[0])
    lo = tc1 / sub["max"]; hi = tc1 / sub["min"]
    ax[3].plot(cgrid, cgrid, "--", color="gray", label="Ideal  S = cores")
    if s > 0:
        ax[3].plot(cgrid, 1 / (s + (1 - s) / cgrid), "-", color="tab:orange",
                   label=f"Amdahl, s = {s:.3f} (limit {limit:.0f})")
    ax[3].errorbar(cc, sub["speedup_core"], yerr=[sub["speedup_core"] - lo, hi - sub["speedup_core"]],
                   fmt="o", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max)")
    ax[3].set(xlabel=f"Physical cores ({cpc} workers per core)",
              ylabel=f"Speedup vs {cpc} workers (1 core)", title="Speedup per physical core")
    ax[3].set_xticks(cc); ax[3].legend(fontsize=8.5, loc="upper left"); ax[3].grid(alpha=.3)
else:
    ax[3].axis("off")
    ax[3].text(0.5, 0.5, "Per-core analysis needs the pool runs\nwith 1 worker and with "
               f"{cpc} workers", ha="center", va="center")

fig.suptitle(f"Process pool, full Yelp file (6.99 M reviews) | {base}", fontsize=11)
fig.tight_layout()
fig.savefig(args.out, dpi=200)
g.round(4).to_csv(args.table, index=False)

print(base)
print(f"T1 = {t1:.1f} s")
print(g.round(3).to_string(index=False))
if have_core:
    print(f"per core (baseline: {cpc} workers = 1 core, {tc1:.1f} s): serial fraction s (median of e) "
          f"= {s:.3f} -> Amdahl limit 1/s = {limit:.0f} cores")
else:
    print("No 1-worker / per-core baseline yet: per-core Amdahl analysis skipped.")
