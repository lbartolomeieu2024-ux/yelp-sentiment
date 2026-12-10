# Experiment results

Results are grouped by approach. The raw timing measurements, resource reports and
validation logs are preserved. All full-data measurements use 6,990,280 reviews and were
taken on the cluster node `fortran`.

| Folder | Contents |
|---|---|
| [processes/](processes/README.md) | Fixed-size process-pool measurements and sample profiles |
| [dask/](dask/README.md) | Fixed-size Dask measurements; the final campaign is in `python312_*/` |
| [polars/](polars/README.md) | Fixed-size Polars measurements and its paired sequential baseline |
| [polars_processes/](polars_processes/README.md) | Spawned Polars processes, paired sequential baseline and 100k profiles |
| [weak/](weak/README.md) | Increasing input sizes for all approaches |
| strong_scaling/ | Combined strong-scaling table, overheads and figure of all approaches |

Two further folders next to `final/` belong to the weak-scaling analysis:

| Folder | Contents |
|---|---|
| `../weak_batch96/`, `../weak_batch16/` | Control runs of the process pool at 32 workers on 6.4 million reviews, with 96 equal tasks and with 16 MiB tasks |
| `../weak_pre_idle/` | Earlier weak-scaling runs of the process pool, made before idle time was measured and replaced by newer ones |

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
  old/                        # previous or failed campaigns, when supplied
  extra/                      # supporting material outside the common layout
```

Folders exist only when their material is available. Older Dask measurements keep a
`runs.csv` with five repetitions per job; the other approaches use one CSV per repetition.
Both formats are supported by the analysis. Resource reports are not Python or syscall
profiles, even when an original handover calls their folder `profile/`.

The final Dask campaign is stored in `dask/python312_*/`: its timing files are under
`evidence/campaign/w<workers>/timings/job<id>/`, together with the validation index, the
sample profiles and a short report.

## Current campaigns

| Experiment | Selected job IDs | Status |
|---|---|---|
| Processes, full data | 43156, 43171, 43201, 43217, 43222, 43230 | Five repetitions at 1/2/4/8/16/32 workers, with worker idle time measured; the earlier campaign (jobs 42662, 42718, 42753, 42767, 42790, 42812) stays in `processes/timings/` and is superseded |
| Sequential for processes | 42614 | Five repetitions; the correctness reference was job 41564 |
| Dask, full data | 43625, 43657, 43723, 43732, 43740, 43745 | Five repetitions at 1/2/4/8/16/32 workers under Python 3.12; all 30 outputs validated against the full sequential table. It replaces the earlier campaign (jobs 42449 to 42453, Python 3.11), kept for reference |
| Polars and sequential, full data | 42442 | Five repetitions per configuration in one allocation; validation passed |
| Polars processes and sequential, full data | 44220 | Five repetitions at 1/2/4/8/16/32 processes plus five sequential runs; 34 validation passes. Both 100k profiles also passed |
| Weak scaling | See `weak/submitted.csv` | Current selections under `weak/n<reviews>/`; older campaigns under `weak/old/` |
| Weak-scaling control runs | 43439 (96 tasks), 43449 (16 MiB tasks) | Process pool, 32 workers, 6.4 million reviews; the idle share falls from 19 % to 6.5 % with 16 MiB tasks |

Sequential baselines remain with their campaigns; their presence does not make different
allocations or input representations interchangeable. Two sequential baselines of the full
data exist: job 42614 (median 2,191.5 s) and job 42442 (median 2,104.4 s, measured in the same
allocation as Polars). Speedups computed against one or the other differ by about 4 %. The
all-approach comparator selects the newest sequential job globally, which is job 42614. For a
campaign-specific comparison, choose its sequential and candidate files explicitly with
`--runs`. Job 44220 now adds a newer paired sequential baseline (median
2,095.534 s); automatic newest-job selection will use it. The combined script
still needs support for the `polars_processes` version before including its curve.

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

The summary CSVs, plots and handover documents inside an approach folder are snapshots of
the campaign they were made from. They are not regenerated automatically and can predate newer
results; the combined tables are in `strong_scaling/` and are rebuilt by running the script
above. Material in `extra/` is retained for reference and reproducibility and is not added
to benchmark input automatically. Yelp input data and large validation tables stay outside
Git.
