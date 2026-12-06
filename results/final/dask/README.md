# Dask — full-data results

Owner: Salim. Selected campaign: 25 overnight measurements of 6,990,280 reviews
on `fortran`, five repetitions at 2, 4, 8, 16 and 32 workers.

| Workers | Job |
|---|---|
| 2 | 42449 |
| 4 | 42450 |
| 8 | 42451 |
| 16 | 42452 |
| 32 | 42453 |

- `timings/job<id>/runs.csv`: the original five-row measurement file, unchanged.
- `timings/job<id>/*_time_v.txt`: unchanged resource reports, with standard names.
- `slurm_logs/`: original campaign logs, including validation job 42454.
- `job_log.txt`: a copy of the supplied submission TSV, not fresh Slurm accounting.
- `summaries/`: copies of the supplied CSV tables and figure exports.
- `extra/handover_20261205/`: the complete original handover, unchanged, including
  its original/daytime evidence, configurations, checksums, reports and builder.

The standard timing files and summaries are copies of material in the original
handover. Automatic comparison reads only `timings/`; it excludes `extra/`, so
the preserved package does not duplicate measurements in the comparison.

All 25 resource reports have successful exits. The supplied validation compares
the saved fifth-repetition table for each worker count; it does not demonstrate
validation of all 25 outputs against a fresh sequential baseline. Existing idle
measurements are retained. The source-code commit was not recorded in the
supplied package; no revision has been guessed. No sample Python/syscall profiles
were supplied in this handover.

To reproduce the original handover, work inside `extra/handover_20261205/` and
follow its `README.txt`. Its relative evidence paths and SHA256 manifest remain
valid. The package's historical output-location suggestions describe the old
layout; new full-data jobs should use `OUT=results/final/dask`.
