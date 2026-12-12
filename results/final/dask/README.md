# Dask: full-data results

Owner: Salim Cherraj. The selected Python 3.12 campaign ran on `fortran` on
7 and 8 December 2026, using 6,990,280 reviews and five repetitions at each
worker count. All 30 full outputs and both separate 10k sample profiles passed
validation against their matching sequential references.

| Workers | Job |
|---|---|
| 1 | 43625 |
| 2 | 43657 |
| 4 | 43723 |
| 8 | 43732 |
| 16 | 43740 |
| 32 | 43745 |

## Layout

- `timings/job<id>/`: 30 timing CSVs and their whole-process resource reports.
- `slurm_logs/`: full-run, preflight and sample profiling logs.
- `sample/profiles/python/job43750/`: seven Python stage profiles and resource report.
- `sample/profiles/syscalls/job43750/`: seven syscall stage summaries and resource report.
- `summaries/`: combined timing rows, stage medians, scaling statistics and figure exports.
- `code_commit.txt`: the measured runner revision.
- `job_log.txt`: submitted job IDs, including preflight and profile jobs; this is a submission record, not Slurm accounting.
- `extra/python312_20261208/`: validation and resource indexes, profile exports,
  preflight results, campaign scripts, completion records and alternative reports.

The report is [the Dask notebook](../../../docs/dask_results_report.ipynb).
Its speedups use one-worker Dask as the baseline. The combined comparison in
`../strong_scaling/` uses the common sequential baseline instead.
New jobs should use `OUT=results/final/dask`.

The full correctness reference was job 41564; the 10k sample reference was job
42419. Reference/output tables and Yelp inputs remain outside the repository.
The 16-worker fifth repetition includes a scheduler heartbeat warning, but its
output validated and its resource report records exit status 0.

The checksum manifest is `extra/python312_20261208/Evidence_SHA256.csv`, with
paths relative to this Dask folder. The original package manifest is retained
beside it as `Evidence_SHA256_original.csv`. Two supporting files named there,
`Analysis_Checks.json` and `environment.json`, were not present in the supplied
repository. No replacement measurements or environment records are inferred.
