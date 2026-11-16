"""Scaling plot for the Yelp sentiment project (Lecture 16 recipe).

Reads results/processes.csv (one row per pool run) and results/sequential.csv and draws:
  time     : median pool time (min-max as error bars) vs workers, with the ideal T1 / n
  speedup  : S(n) = T1 / Tn with the ideal line S = n and Amdahl's law for the serial fraction s
  efficiency: E(n) = S(n) / n

Baseline T1 = the same program with ONE worker (median of the pool runs with workers = 1).
While there are no 1-worker pool runs, it falls back to the sequential program on the same
node (the plot says so in its title) and skips the Amdahl curve, which needs the 1-worker baseline.

Serial fraction from each measurement: e = (1/S - 1/n) / (1 - 1/n). If e stays flat, Amdahl
explains the plot; if it grows with n, something else is in the way (overhead, shared memory).

Usage (from the repo folder):
  python scripts/plot_scaling.py
  python scripts/plot_scaling.py --seq results/sequential.csv --proc results/processes.csv \
         --out results/scaling_plot.png --table results/scaling_table.csv
"""
import argparse
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--seq", default="results/sequential.csv")
ap.add_argument("--proc", default="results/processes.csv")
ap.add_argument("--out", default="results/scaling_plot.png")
ap.add_argument("--table", default="results/scaling_table.csv")
args = ap.parse_args()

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

# Amdahl only makes sense when T1 is the same program with one worker: with another program
# as baseline (the sequential one) the serial fraction would absorb the extra work of the pool.
if fallback:
    g["serial_fraction_e"] = np.nan
    s, limit, amdahl = None, None, None
else:
    with np.errstate(divide="ignore", invalid="ignore"):
        g["serial_fraction_e"] = np.where(n > 1, (1 / g["speedup"] - 1 / n) / (1 - 1 / n), np.nan)
    e_used = g.loc[g["workers"] > 1, "serial_fraction_e"].clip(lower=0)
    s = float(e_used.median()) if len(e_used) else 0.0
    limit = 1 / s if s > 0 else float("inf")
    amdahl = 1 / (s + (1 - s) / grid)

fig, ax = plt.subplots(1, 3, figsize=(15, 4.6))

ax[0].errorbar(n, g["median"], yerr=[g["median"] - g["min"], g["max"] - g["median"]],
               fmt="o-", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max)")
ax[0].plot(grid, t1 / grid, "--", color="gray", label="Ideal  T1 / n")
ax[0].set(xlabel="Number of workers n", ylabel="Time (s)", title="Time")
ax[0].set_xscale("log", base=2); ax[0].set_yscale("log"); ax[0].set_xticks(n)
ax[0].get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
ax[0].legend(fontsize=8.5); ax[0].grid(alpha=.3, which="both")

ax[1].plot(grid, grid, "--", color="gray", label="Ideal  S = n")
if amdahl is not None:
    ax[1].plot(grid, amdahl, "-", color="tab:orange",
               label=f"Amdahl, s = {s:.3f} (limit {limit:.1f})")
ax[1].errorbar(n, g["speedup"], yerr=[g["speedup"] - g["speedup_lo"], g["speedup_hi"] - g["speedup"]],
               fmt="o", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max)")
ax[1].set(xlabel="Number of workers n", ylabel="Speedup  S(n) = T1 / Tn", title="Speedup")
ax[1].set_xticks(n); ax[1].legend(fontsize=8.5, loc="upper left"); ax[1].grid(alpha=.3)

ax[2].plot(n, g["efficiency"], "o-", color="tab:green", ms=7)
ax[2].axhline(1, ls="--", color="gray")
for x, y in zip(n, g["efficiency"]):
    ax[2].annotate(f"{y:.0%}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9)
ax[2].set(xlabel="Number of workers n", ylabel="Efficiency  E(n) = S(n) / n", ylim=(0, 1.15),
          title="Efficiency")
ax[2].set_xticks(n); ax[2].grid(alpha=.3)

fig.suptitle(f"Process pool, full Yelp file (6.99 M reviews) | {base}", fontsize=11)
fig.tight_layout()
fig.savefig(args.out, dpi=200)
g.round(4).to_csv(args.table, index=False)

print(base)
print(f"T1 = {t1:.1f} s")
print(g.round(3).to_string(index=False))
if fallback:
    print("No 1-worker pool runs yet: Amdahl curve and serial fraction need them, so they are skipped.")
else:
    print(f"serial fraction s (median of e) = {s:.3f} -> Amdahl limit 1/s = {limit:.1f}")
