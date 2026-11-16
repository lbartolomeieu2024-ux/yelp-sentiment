"""Scaling plot for the Yelp sentiment project.

Reads results/sequential.csv and results/processes.csv (the files written by
run_sequential.py and run_processes.py) and draws:
  left : speedup  S(p) = T_seq / T(p)  vs number of workers, with the ideal line
         S = p and an Amdahl-style model T(p) = a + b/p fitted to the pool times
  right: parallel efficiency S(p) / p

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

seq = pd.read_csv(args.seq)
proc = pd.read_csv(args.proc)
# Baseline = sequential runs on the SAME node(s) as the pool runs (a run on another node,
# e.g. the first one on julia, is not comparable).
same_node = seq[seq["node"].isin(set(proc["node"]))]
if len(same_node):
    seq = same_node
t_seq = seq["elapsed_s"].median()            # baseline: sequential program

g = proc.groupby("workers")["elapsed_s"].agg(["median", "min", "max", "count"]).reset_index()
g["speedup"] = t_seq / g["median"]
g["speedup_lo"] = t_seq / g["max"]           # slowest run -> lowest speedup
g["speedup_hi"] = t_seq / g["min"]
g["efficiency"] = g["speedup"] / g["workers"]
p = g["workers"].to_numpy(float)

# Amdahl-style model on the pool times: T(p) = a + b/p  (a = part that does not shrink,
# b = work that is shared among the workers). Least squares on x = 1/p.
b, a = np.polyfit(1 / p, g["median"].to_numpy(), 1)
a = max(a, 0.0)
grid = np.linspace(1, p.max() * 1.05, 300)
model = t_seq / (a + b / grid)
frac_serial = a / (a + b)                    # share of the 1-worker pool time that does not scale

fig, ax = plt.subplots(1, 2, figsize=(11.5, 4.5))
ax[0].plot(grid, grid, "--", color="gray", label="Ideal  S = p")
ax[0].plot(grid, model, "-", color="tab:orange",
           label=f"Amdahl-style fit  T(p)=a+b/p\n(a = {a:.0f} s, b = {b:.0f} s)")
ax[0].errorbar(p, g["speedup"],
               yerr=[g["speedup"] - g["speedup_lo"], g["speedup_hi"] - g["speedup"]],
               fmt="o", color="tab:blue", capsize=3, ms=7, label="Measured (median, min-max of 3 runs)")
ax[0].set(xlabel="Number of workers p", ylabel="Speedup  T_seq / T(p)",
          title="Strong scaling, full Yelp file (6.99 M reviews)")
ax[0].set_xticks(p); ax[0].legend(fontsize=8.5, loc="upper left"); ax[0].grid(alpha=.3)

ax[1].plot(p, g["efficiency"], "o-", color="tab:green", ms=7)
ax[1].axhline(1, ls="--", color="gray")
for x, y in zip(p, g["efficiency"]):
    ax[1].annotate(f"{y:.0%}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9)
ax[1].set(xlabel="Number of workers p", ylabel="Efficiency  S(p) / p", ylim=(0, 1.15),
          title="Parallel efficiency")
ax[1].set_xticks(p); ax[1].grid(alpha=.3)

fig.tight_layout()
fig.savefig(args.out, dpi=200)
g.round(3).to_csv(args.table, index=False)

print(f"T_seq = {t_seq:.1f} s  (median of {len(seq)} sequential runs on {sorted(set(seq['node']))})")
print(g.round(3).to_string(index=False))
print(f"fit: a = {a:.1f} s (does not scale), b = {b:.1f} s (shared among workers) "
      f"-> non-scaling share of 1-worker pool time = {frac_serial:.1%}")
