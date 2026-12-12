# Experiment results

Results are grouped by approach. The raw timing measurements, resource reports and
validation logs are preserved. All full-data measurements use 6,990,280 reviews and were
taken on the cluster node `fortran`.

| Folder | Contents |
|---|---|
| [processes/](processes/README.md) | Fixed-size process-pool measurements and sample profiles |
| [dask/](dask/README.md) | Python 3.12 Dask measurements, logs, sample profiles and summaries |
| [polars/](polars/README.md) | Fixed-size Polars measurements and its paired sequential baseline |
| [polars_processes/](polars_processes/README.md) | Spawned Polars processes, paired sequential baseline and 100k profiles |
| [weak/](weak/README.md) | Increasing input sizes for all approaches |
| strong_scaling/ | Combined strong-scaling table, overheads and figure of all approaches |
| profile_campaign/ | Index, input manifest, task counts and submitted script of the 1,000,000-review profiling campaign |

The retained batch-size control folders next to `final/` belong to the weak-scaling analysis:

| Folder | Contents |
|---|---|
| `../weak_batch96/`, `../weak_batch16/` | Control runs of the process pool at 32 workers on 6.4 million reviews, with 96 equal tasks and with 16 MiB tasks |

## Common layout

```text
<approach>/
  README.md
  code_commit.txt             # when supplied
  job_log.txt                 # accounting or submission record, as documented
  timings/job<id>/            # active timing CSVs and *_time_v.txt reports
  slurm_logs/                 # when supplied
  sample/timings/             # optional small-input measurements
  sample/profiles/python/     # optional Python profiles
  sample/profiles/syscalls/   # optional syscall profiles
  summaries/                  # derived tables and figures, when supplied
  extra/                      # supporting material outside the common layout
```

The 1,000,000-review profiling campaign (`jobs/profile_campaign.sbatch`, see
`docs/profiling.md`) adds new `job<id>` folders under each approach's existing
`profiles/{python,syscalls}/` and `slurm_logs/` (sequential: `results/sequential/`). Earlier
profiles are kept. `profile_campaign/campaign_index.csv` lists every run with its job ID, task
setting, validation, worker participation and paths. These runs are diagnostics: they add no
timing rows.

Folders exist only when their material is available. Older Dask measurements keep a
`runs.csv` with five repetitions per job; the other approaches use one CSV per repetition.
Both formats are supported by the analysis. Resource reports are not Python or syscall
profiles, even when an original handover calls their folder `profile/`.

The final Dask campaign follows this layout directly under `dask/`. Supporting
records, campaign scripts and alternative reports are in `dask/extra/python312_20261208/`.

## Current campaigns

| Experiment | Selected job IDs | Status |
|---|---|---|
| Processes, full data | 43156, 43171, 43201, 43217, 43222, 43230 | Five repetitions at 1/2/4/8/16/32 workers, with worker idle time measured |
| Sequential for processes | 42614 | Five repetitions; the correctness reference was job 41564 |
| Dask, full data | 43625, 43657, 43723, 43732, 43740, 43745 | Five repetitions at 1/2/4/8/16/32 workers under Python 3.12; all 30 outputs validated against the full sequential table. The selected Python 3.12 campaign |
| Polars and sequential, full data | 42442 | Five repetitions per configuration in one allocation; validation passed |
| Polars processes and sequential, full data | 44220 | Five repetitions at 1/2/4/8/16/32 processes plus five sequential runs; 34 validation passes. Both 100k profiles also passed |
| Weak scaling | See `weak/submitted.csv` | Current selections under `weak/n<reviews>/` |
| Weak-scaling control runs | 43439 (96 tasks), 43449 (16 MiB tasks) | Process pool, 32 workers, 6.4 million reviews; the idle share falls from 19 % to 6.5 % with 16 MiB tasks |

Sequential baselines remain with their campaigns; their presence does not make different
allocations or input representations interchangeable. Two sequential baselines of the full
data exist: job 42614 (median 2,191.5 s) and job 42442 (median 2,104.4 s, measured in the same
allocation as Polars). Speedups computed against one or the other differ by about 4 %. The
all-approach comparator selects the newest sequential job globally. For a
campaign-specific comparison, choose its sequential and candidate files explicitly with
`--runs`. Job 44220 now adds a newer paired sequential baseline (median
2,095.534 s), currently selected by the combined comparison. Its table, overhead
summary and plots include `polars` (threads) and `polars_processes` as separate
implementations. Regenerate the saved snapshots with the analysis command below.

## Analysis and future runs

- `scripts/analysis/strong_scaling_all.py` reads the active approach folders together and
  keeps the newest job of each configuration.
- `scripts/analysis/strong_scaling_comparison.py --dir results/final/polars` reads one
  approach (replace `polars` as needed). Dask needs an explicit matching sequential baseline
  through `--runs` for sequential-relative speedup.
- `scripts/analysis/weak_scaling_comparison.py` reads `weak/n<reviews>/`.
- `old/` and `extra/` are excluded from the automatic strong-scaling input.

For new shared-job submissions, set `OUT=results/final/<approach>` for full data, or
`OUT=results/final/<approach>/sample` for sample runs. Set the same `OUT` for a campaign's
sequential baseline. Weak jobs use `OUT_ROOT=results/final/weak`.

Summary CSVs, plots and handover documents are snapshots of the campaign they were made from. They are not regenerated automatically and can predate newer
results; the combined tables are in `strong_scaling/` and are rebuilt by running the script
above. Material in `extra/` is retained for reference and reproducibility and is not added
to benchmark input automatically. Yelp input data and large validation tables stay outside
Git.
