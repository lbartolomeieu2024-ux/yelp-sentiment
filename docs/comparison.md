# Comparing completed benchmark runs

Each shared job saves one measurement per repetition. The analysis reads those
measurements after the jobs finish; it does not rerun scoring or validation.

Committed results use approach folders: `results/final/processes/`, `dask/`,
`polars/` and `polars_processes/`; weak-scaling results remain under `results/final/weak/`.
See [the results index](../results/final/README.md) for current campaigns.
The layout below is relative to an approach folder when `OUT` is set there.
For example, use `--dir results/final/polars` with the regular comparator.
`strong_scaling_all.py` scans active approach folders together and excludes
`old/`, `extra/`, sample, profile and weak-scaling directories. The loader supports
both multirow timing files and individual repetition CSVs, without loading the
preserved original handover package. Existing summaries are retained snapshots.
The combined strong-scaling outputs are saved in `results/final/strong_scaling/`.

The combined comparison includes both **Polars threads** (`polars`) and
**Polars processes** (`polars_processes`) as distinct curves. A worker means a
Polars thread for the former and a Python process with one computational thread
for the latter. It selects the highest job-folder number per version and worker
count, then uses the newest sequential job as one common baseline. The selected
baseline job and seconds are included in the comparison CSV and printed summary.
With the current evidence, this is job 44220 at 2,095.534 seconds. Consequently,
combined speedups can differ from reports using campaign-specific baselines.
These are comparisons across campaigns, not measurements from one shared allocation.

```bash
# Combined comparison, including both Polars implementations
.venv/bin/python scripts/analysis/strong_scaling_all.py

# Full data for one approach and its baseline
.venv/bin/python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars

# Polars processes and its paired sequential baseline
.venv/bin/python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars_processes

# Prepared sample
.venv/bin/python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars/sample

# Compute time instead of elapsed compute + table + write time
.venv/bin/python scripts/analysis/strong_scaling_comparison.py --metric compute_s
```

Results are organized as follows (sample runs use `results/final/sample/`):

```text
results/final/
  timings/job123/dask_w4_rep1.csv
  timings/job123/dask_w4_rep1_time_v.txt
  profiles/python/job124/dask_w4_rep1/startup.prof
  profiles/python/job124/dask_w4_rep1/compute.prof
  profiles/python/job124/dask_w4_rep1_time_v.txt
  profiles/syscalls/job125/dask_w4_rep1/compute.csv
  summaries/strong_scaling_table.csv
  summaries/strong_scaling_plot.png
```

Sentiment tables used for validation remain under `TABLE_ROOT/job<id>/`, normally
`~/scratch/yelp_tables/job<id>/`. Profiling runs validate their output but produce
no benchmark timing row. Existing saved files are not moved or renamed.

The comparison keeps version, configuration, worker count, review count, cache
label, node and allocated CPUs separate. It reports the median, minimum, maximum
and number of distinct repetitions, together with stage medians. A group needs
at least five repetitions to be complete. Stage medians are calculated
individually; their sum need not equal the median total.

Speedup is the sequential one-worker median divided by the candidate median.
The sequential baseline must have the same review count, node, cache label and
timing/warm-up protocol. An incomplete, missing or ambiguous baseline leaves
speedup blank and adds an explanatory status. CPU allocations are reported and
kept separate within each approach; this does not establish a same-job,
same-CPU pandas/Polars comparison.

By default, the strong-scaling script selects the latest job folder for each
configuration using recorded run dates (file modification times are a fallback).
It never fills incomplete latest submissions with older measurements. Selected
job folders are included in the CSV. Different input sizes, cache labels and
nodes receive separate plots.
Jobs that fail before saving any timing CSV are absent from this selection;
inspect the Slurm logs rather than assuming an older available result is current.

Select runs that used the same reviews and code revision. Review counts alone
cannot establish input identity. If you rerun an experiment, select the desired
job folders explicitly rather than mixing submissions with repeated repetition
numbers:

```bash
.venv/bin/python scripts/analysis/strong_scaling_comparison.py \
  --runs 'results/final/timings/job123/*.csv' \
         'results/final/timings/job125/*.csv'
```

Duplicate repetition numbers within a group are rejected. Select five sequential
measurements as well as the candidate measurements; a single reference-creation
run is sufficient for correctness validation but not for a timing comparison.

Weak scaling uses `scripts/analysis/weak_scaling_comparison.py`, with the same
shared median/repetition functions in `src/comparison.py`. It reads
`results/final/weak/n<reviews>/timings/job<id>/*.csv` and writes its existing
efficiency table and plot under `results/final/weak/summaries/`. Older weak-scaling
`n<reviews>/runs.csv` files remain supported. The regular comparison reads only
its direct `timings/` folder, keeping sample, weak-scaling and profile runs apart.
