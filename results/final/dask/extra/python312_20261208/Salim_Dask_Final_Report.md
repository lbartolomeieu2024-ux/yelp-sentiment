# Salim Cherraj - Dask Python 3.12 handover

Completed campaign, 7-8 December 2026. All 30 full-data Dask outputs passed comparison with the same full-data sequential reference. Both requested 10k sample profiles also passed output validation. No further Slurm runs are required for these completed strong-scaling and profiling tasks.

## Results to use in the final analysis

| Workers | Allocated CPUs | Runs | Median (s) | Min-max (s) | Speedup vs Dask w1 | Efficiency |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 5 | 2,202.792 | 2,198.402-2,244.028 | 1.00x | 100.0% |
| 2 | 4 | 5 | 1,204.024 | 1,141.622-1,357.535 | 1.83x | 91.5% |
| 4 | 8 | 5 | 626.600 | 614.045-654.741 | 3.52x | 87.9% |
| 8 | 16 | 5 | 310.248 | 309.623-312.953 | 7.10x | 88.8% |
| 16 | 32 | 5 | 175.775 | 174.498-181.475 | 12.53x | 78.3% |
| 32 | 64 | 5 | 103.344 | 101.109-108.296 | 21.32x | 66.6% |

Use this Python 3.12 campaign as the primary Dask strong-scaling evidence. It contains five repetitions at each of 1, 2, 4, 8, 16 and 32 worker processes. Every full run processes 6,990,280 reviews and validates all 3,404,085 business/month groups. Earlier Python 3.11 results remain historical and should not be pooled with this campaign.

Median runtime falls from 2,202.792 seconds with one Dask worker to 103.344 seconds with 32: a 21.32x speedup relative to one-worker Dask, and 66.6% efficiency relative to that baseline. This is not a speedup against a standalone sequential runner.

## Validation evidence and scope

src/validation.py was invoked by the shared runner after writing each full-data output, outside the measured stages. Each of the 30 original Slurm logs contains VALIDATION PASS against Mario's sequential job41564 reference. Both sample profiles validate against sequential job42419 across 9,961 groups. Validation_Index.csv maps every check to its saved log. The compact package excludes the large output/reference tables; this handover audits their cluster validation evidence rather than repeating the comparisons locally.

## Runtime environment and experiment settings

Code commit: 06246e4ac84bc8c3fa3803a86df88bcc9fe5bc3b. Python 3.12.15; Dask/distributed 2026.8.0; PyArrow 25.0.0; Polars 2.0.0; VADER 3.3.2. The recorded environment includes VADER source and lexicon SHA-256 values, and the launcher checks the environment before and after runs. It uses Mario's existing environment read-only.

Node fortran; one worker thread per Dask process; one task per input Parquet file; 4,096-row batches; 3,072 MiB Dask memory limit per worker; at most 2 x workers tasks in flight; driver merges partial aggregates in place. The full input is /home/pc36/data/yelp/parquet_64. This is fixed-input strong scaling, with 2 x workers allocated Slurm CPUs. Worker counts and repetitions ran serially through dependencies.

## What the timing columns mean

elapsed_s = compute_s + table_s + write_s. It excludes imports, cluster startup, synthetic warm-up, validation and shutdown. startup_s is recorded separately. Merge occurs inside compute and must not be added again. read_s, score_s and aggregate_s are intentionally NaN for these parallel elapsed-mode runs. idle_s measures unused task-occupancy capacity in worker-seconds, not operating-system CPU idle time. The warm cache label is metadata; it does not prove a controlled warm filesystem cache.

## Sample Python profiling

Job43750 profiled the matching 10,000-review sample with four workers, separately from benchmark runs. All seven requested stages are saved as .prof files: startup, compute, read, score, merge, table and write. The scoring profile highlights VADER negation handling, string lowercasing and idiom processing. Driver compute includes event-loop and wait functions. Use these as qualitative diagnostics; instrumentation, nested profiling and combined worker statistics make their totals and cumulative counts unsuitable as additive wall-clock stage percentages.

## Sample syscall profiling

The second sample run used strace with worker/thread following and produced seven stage CSVs. The score-stage summary includes futex, read, clock_nanosleep and epoll_wait. Their durations include waiting and overlap across threads/processes; read does not by itself identify disk I/O. Calls may overlap stage boundaries. Do not equate the sum of traced seconds with elapsed runtime or infer an I/O bottleneck from it. The shared profiler deletes the raw trace after producing these summaries.

## Why this campaign replaced the earlier one

The earlier Python 3.11 Dask output disagreed with the team's Python 3.12 sequential reference for a near-zero VADER sum. The prior paired replay (job43621) showed that floating-point summation differed in sign between runtimes; VADER's punctuation adjustment amplified this into +0.1491 versus -0.1491. This was an environment compatibility issue for that disputed review. The new preflight reproduced the reference under Python 3.12, then every full output passed canonical validation. Neither the sequential reference nor the validator was relaxed. The old diagnostic replay log is outside this compact campaign archive.

## Limitations and remaining group work

Node load and run order were not controlled. In the two-worker series, end-of-run load samples ranged from 3.8 to 721.18 and runtime ranged from 1,141.622 to 1,357.535 seconds. These are node-wide load snapshots, not process CPU utilization or proof of a causal timing effect. No outliers were discarded. Five repetitions support descriptive ranges, not strong significance claims.

The w16 repetition-5 resource log includes a scheduler heartbeat communication error. Its output validated, timing row was saved and exit status was 0. Preserve this warning; it did not prevent successful completion.

The remaining work is to integrate these results and profiles into the group report/presentation, publish the evidence on GitHub, and select compatible sequential/other-method baselines for comparisons. This package does not establish completion of other members' weak-scaling or profiling tasks. Keep full-data strong outputs separate from smaller weak-scaling inputs.

