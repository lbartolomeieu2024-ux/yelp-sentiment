# Polars processes

Gui's completed campaign: job 44220, node `fortran`, 10 December 2026.
The original threaded results remain in [polars/](../polars/README.md).

The runner is `scripts/run_polars_processes.py`. Each spawned process uses one
computational thread and receives distinct Parquet batches. The full campaign
uses five sequential repetitions and five repetitions at each of 1, 2, 4, 8,
16 and 32 processes.

The output layout is:

```text
timings/job<id>/                 Full dataset timings and resource reports
slurm_logs/                     Full campaign progress and validation logs
code_commit_job<id>.txt          Revision recorded by the campaign
profile/slurm_logs/              Logs from the separate 100k profiling runs
profile/profiles/python/job<id>/ Python profiles and workers.csv
profile/profiles/syscalls/job<id>/ System call profiles
```

`jobs/polars_campaign.sbatch` produces the full dataset outputs. The 100k
profiling runs are submitted separately, or after the campaign in a wrapper
job, using `DATASET=profile` and `OUT=results/final/polars_processes/profile`.
See [profiling instructions](../../../docs/profiling.md).

## Verified results

All 35 full-data timing rows contain 6,990,280 reviews, with repetitions 1-5
for each configuration. The first sequential run created the reference; all
34 subsequent runs passed validation across 3,404,085 business/month groups.
All 38 resource reports and Slurm steps exited successfully. No traceback was
found in the supplied logs. Both 100k profiles passed validation across 96,952
groups; each profile's four worker records total 100,000 reviews.

| Version | Processes | Median seconds | Min-max seconds | Speedup |
|---|---:|---:|---:|---:|
| Sequential | 1 | 2095.534 | 2094.641-2119.738 | 1.00 |
| Polars processes | 1 | 2081.039 | 2057.750-2157.555 | 1.01 |
| Polars processes | 2 | 1066.178 | 1060.834-1076.092 | 1.97 |
| Polars processes | 4 | 543.950 | 542.073-546.156 | 3.85 |
| Polars processes | 8 | 326.770 | 316.994-335.524 | 6.41 |
| Polars processes | 16 | 171.660 | 168.808-176.325 | 12.21 |
| Polars processes | 32 | 94.986 | 94.266-96.998 | 22.06 |

Each row uses five repetitions. Speedup uses this campaign's sequential median.
The 32-process efficiency is about 69%. Recorded end-of-run node loads range
from 3.14 to 25.41; the logs also retain starting load. Load snapshots do not
prove that contention or thermal throttling was absent throughout a run.

## Timing and profiling limits

`elapsed_s` measures compute + table + write, excluding warm-up, validation,
shutdown and worker preparation. Its stage sum agrees within 0.001 seconds
after CSV rounding. Worker reading/scoring overlap, so their summed durations
are not presented as elapsed stage times. Merge time is already inside compute.

Process startup is lazy: `startup_s` covers imports and pool setup but does not
include all worker spawning/readiness, which occurs in the untimed preparation
step. Do not interpret it as complete process-startup overhead. The 32-process
median whole-invocation resource-report time is 120.95 seconds, compared with
94.986 seconds for the measured pipeline. Whole-invocation time also includes
validation and other work, so the difference cannot all be called startup.

The Python profile attributes about 99.6% of recorded worker busy time to the
score stage (VADER plus classification). The four processes handle approximately
25,000 reviews each. Profiling times are diagnostic and excluded from benchmark
rows. Syscall summaries include blocking/synchronization across processes and
threads; their summed durations can exceed wall time. Neither syscall errors
nor large futex durations alone demonstrate a failed computation or GIL stall.

The campaign reserved 64 Slurm CPUs and 128 GiB throughout; each step used
2 x its worker count CPUs. This controls the node/allocation but reserves more
resources than smaller configurations use. `cache=warm` is a recorded setting,
not evidence of enforced cache state. JSON/Parquet preparation is outside timing.

`code_commit_job44220.txt` records revision
`89ed26d2d31b85c2143a7746825e1c21817ed1bf`. The exact outer submitted wrapper
could not be retrieved after completion; the original progress logs and Slurm
accounting are included. All 118 archive files were imported unchanged.

Large summary tables stay in cluster scratch storage; input datasets are not
included. The combined strong-scaling script includes `polars_processes` as a
separate implementation from Polars threads. Run
`python scripts/analysis/strong_scaling_all.py` to regenerate the shared comparison.
