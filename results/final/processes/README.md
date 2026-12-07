# Processes ? full-data results

Owner: Mario.

Runs follow the team guide (MEMBER=mario, VERSION=processes) on node fortran, full Yelp file
(6,990,280 reviews), 5 repetitions per configuration (`REPS=1-5%1`).

## Overnight runs (the ones used)

As agreed with the team, all full-data configurations were rerun starting at 03:00 on 5 Dec, when
fortran is quiet: sequential, then processes with 1, 2, 4, 8, 16 and 32 workers, one configuration
at a time. A small chaining job submitted each configuration after the previous one finished with
COMPLETED and VALIDATION PASS (the QOS allows only 8 submitted jobs and 64 CPUs per user). The job
IDs are in `job_log.txt`. The original handover mentions `slurm_logs/`, but those
logs were not included in the committed package. The validation reference is the
sequential table of job 41564 (same input, same number of reviews).

## Daytime runs (not used, kept in `old/daytime/`)

Runs from 2-4 Dec, under heavy node load (load average up to ~480 at job start): repetitions of
the same configuration differed by up to ~25 %, and the 1-worker pool looked faster than the
sequential program, so they were not used for the comparison. Several sequential repetitions also
failed with `OSError: [Errno 5] Input/output error` while reading the shared JSON over NFS.

## Sample and profiling (4 Dec)

| Step | Slurm job | Notes |
|---|---|---|
| sample Parquet prep | 42418 | `slurm_logs/slurm-42418.out` |
| sample sequential reference | 42419 | job name `bench-sample` |
| profile, python | 42421 | run with `--start-method spawn`: with the default fork, workers inherit the driver's active cProfile (Python 3.12) and fail with "Another profiling tool is already active" (job 42420) |
| profile, syscalls | 42422 | default fork |

Profiled runs check correctness but do not write benchmark timing rows.

## Comparison

`summaries/` was made with `scripts/analysis/strong_scaling_comparison.py --dir results/final/processes --runs ...`
listing the overnight jobs explicitly. `code_commit.txt` has the code revision used.

## Current campaign selection

The active full-data campaign is Irene's rerun of 6 Dec with worker idle time measured:
jobs 43156, 43171, 43201, 43217, 43222 and 43230 (processes with 1, 2, 4, 8, 16 and 32
workers, five repetitions each), with the overnight sequential job 42614 as baseline. The
overnight processes jobs 42662, 42718, 42753, 42767, 42790 and 42812 (5 Dec) are kept in
`timings/` as the earlier campaign; their medians are within 1-9% of the rerun.
`summaries/` is a snapshot of the 5 Dec campaign; the combined, current tables are in
`../strong_scaling/`.

## Full-data profile (7 Dec)

Job 43509: `--profile python --start-method spawn`, 16 workers, full file, VALIDATION PASS.
Reports are in `profiles/python/job43509/processes_w16_rep1/` and the Slurm log in
`slurm_logs/slurm-bench-43509_1.out`. Worker scoring is dominated by VADER
(`_negation_check` 34%, `str.lower` 28%, `_special_idioms_check` 12%); reading is about 1% of
worker time. The written interpretation is in `docs/member_d_report_draft.md`.

The profile paths and failed-profile evidence under `sample/` are retained.
