# Polars sample profiling

Gui's profiling runs on 7 December 2026, on node `fortran`.
Inputs: the matching 10,000-review `sample_10k.json` and
`sample_10k_parquet_final` inputs, kept outside Git.

| Job | Run | Result |
|---|---|---|
| 43477 | Sequential, one worker; creates the sample reference | Completed, exit 0 |
| 43478 | Polars, four threads; Python stage profiles | Completed, exit 0; validation passed |
| 43479 | Polars, four threads; syscall stage profiles | Completed, exit 0; validation passed |

Both Polars output tables matched the sequential reference across 9,961
business/month groups. Large output tables remain in cluster scratch storage.

- `timings/job43477/`: one sample baseline timing and its resource report.
- `profiles/python/job43478/`: seven stage profiles and a resource report.
- `profiles/syscalls/job43479/`: seven stage summaries, interpretation notes,
  and a resource report.
- `slurm_logs/`: original logs, including validation and Python profile summaries.
- `job_log.txt`: Slurm completion, exit codes and elapsed times.
- `code_commit.txt`: cluster checkout revision recorded when packaging the results.

The Python score stage took about 14.44 seconds under profiling; reading took
about 0.019 seconds and aggregation about 0.009 seconds. VADER dominates this
sample profile. These instrumented durations are diagnostic, not benchmark
measurements. The enclosing compute profile excludes the separately profiled
nested stages. Syscall `traced_s` sums durations across threads and can exceed
elapsed time; syscall error counts alone do not indicate a failed run.

Profiling runs do not append benchmark timing rows. These sample results are
separate from the full-data strong-scaling campaign in `../timings/job42442/`.
