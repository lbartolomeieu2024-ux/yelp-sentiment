# Stage profiling

The [historical sequential analysis](sequential_results_report.ipynb) characterizes the original
workload using the saved [baseline profiling evidence](../results/sequential/).
Current runner profiling instructions follow below.

Every current runner supports one profiling mode at a time:

```bash
# Cluster terminal, after exporting a matching REFERENCE_TABLE:
DATASET=profile VERSIONS=polars WORKER_LIST=4 REPS=1 \
  EXTRA="--profile python" bash jobs/submit_all.sh

DATASET=profile VERSIONS=polars WORKER_LIST=4 REPS=1 \
  EXTRA="--profile syscalls" bash jobs/submit_all.sh
```

`polars` selects the original threaded runner. For the new process experiment,
first create and export a sequential `REFERENCE_TABLE` for the same
`sample_100k.json` used to prepare `sample_100k_parquet/`. Clear any input paths
or review limit left over from a full-data run before using these defaults:

```bash
unset INPUT_JSON INPUT_PARQUET N_REVIEWS

DATASET=profile OUT=results/final/polars_processes/profile \
  VERSIONS=polars_processes WORKER_LIST=4 REPS=1 \
  EXTRA="--profile python" bash jobs/submit_all.sh

DATASET=profile OUT=results/final/polars_processes/profile \
  VERSIONS=polars_processes WORKER_LIST=4 REPS=1 \
  EXTRA="--profile syscalls" bash jobs/submit_all.sh
```

These commands divide 100,000 reviews among four processes, each using one
computational thread. Python profiling keeps each worker's read, score and
aggregate profiles, as well as combined profiles for those stages.
`workers.csv` records the batches, review count and elapsed task times for each
worker. The workers' times overlap and must not be added together as the elapsed
time of the run. Neither profiling mode appends benchmark timing rows.

`--profile python` measures Python function calls using cProfile. A bare
`--profile` remains equivalent to Python mode. `--profile syscalls` uses strace;
there is no combined mode. Omit the option for normal benchmark measurements.

```text
results/final/profiles/
  python/job123/polars_w4_rep1/
    startup.prof
    compute.prof
    read.prof
    score.prof
    aggregate.prof
    table.prof
    write.prof
  syscalls/job124/polars_w4_rep1/
    startup.csv
    compute.csv
    read.csv
    score.csv
    aggregate.csv
    table.csv
    write.csv
    README.txt
```

Whole-process `time -v` reports sit beside the run directories, with the run
name ending in `_time_v.txt`. Sample jobs use `results/final/sample/`; weak
jobs use their existing `n<reviews>/` roots. Direct Python invocation defaults
to `<output>.profiles/<mode>/`. `--profile-dir` sets the final run directory
directly. Existing profile directories are never overwritten.

The main stages are startup, compute, table and write. Sequential/template
also mark read and score; Polars marks read, score and aggregate. Process-pool
and Dask mark worker read/score and driver merge without restructuring their
streaming pipelines. Nested stages take precedence over their parent, avoiding
duplicate attribution. Python mode combines worker call statistics separately.

For syscalls, the runner re-executes once under `strace -f -ttt -T`. One tracer
follows the driver, subprocesses and native threads. Markers identify existing
stage boundaries; tracing is not repeatedly attached and detached. After exit,
`src/syscall_profile.py` builds one CSV per marked stage and removes the temporary
raw trace. Only stage-boundary metadata is kept in memory, not all syscall records.

Each syscall CSV has `syscall`, `calls`, `errors` and `traced_s`. Counts mean calls
overlapping the stage; a long blocking call can appear in more than one stage.
Its duration is split across the overlapping marked intervals. Thread activity
uses the owning process's stage; worker-local stages override the driver, while
scheduler/background activity falls back to the active driver stage. These are
execution-phase labels, not proof that a particular syscall was caused by VADER.

Imports before the stage markers, warm-up, validation and engine shutdown are
excluded from stage summaries. Marker writes are excluded too. A marked stage
with no observed calls still gets a header-only CSV. `traced_s` adds durations
across threads/processes, including blocking; it is neither elapsed human time
nor pure kernel CPU time. Profiling changes execution speed and scheduling, so
use it diagnostically, starting with the sample. Neither mode emits benchmark
timing rows. Both write the sentiment table and use the normal validation.

Syscall mode needs Linux/WSL, an installed `strace`, and permission to trace
processes on the machine. On Ubuntu/WSL install it with `sudo apt install strace`.
If the tracer is missing or blocked, the run fails explicitly rather than
substituting another profiler. `strace` is an OS utility, not a pip dependency.

## Profiling campaign: every method on one 1,000,000-review sample

The earlier profiles used different samples (10k, 100k, full data), worker counts and settings, so
they cannot be compared with each other. `jobs/profile_campaign.sbatch` profiles every method on
the same random sample of **1,000,000 reviews**, at every worker count, in both modes, one run at a
time inside one allocation:

| Method | Worker counts | Task setting used by the campaign | Start method |
|---|---|---|---|
| sequential | 1 | one process | - |
| processes | 1, 2, 4, 8, 16, 32 | `--batch-size 4194304` (4 MiB JSON byte ranges) | fork (as the benchmark) |
| dask | 1, 2, 4, 8, 16, 32 | one task per Parquet part, 4,096-row batches, `--memory-limit 3072MiB` | Dask default (spawn) |
| polars (threads) | 1, 2, 4, 8, 16, 32 | one table; the Rust engine shares rows between threads | threads |
| polars_processes | 1, 2, 4, 8, 16, 32 | slices of at most 1,024 reviews | spawn |

Python and syscall profiling make 2 x 25 = 50 profiled runs, plus one normal sequential run that
creates the correctness reference of this sample (51 runner invocations).

**Profiles are diagnostics, not benchmarks.** Profiling slows the code and changes scheduling (the
10k test ran about four times slower under cProfile). No run appends a benchmark timing row, and
the strong- and weak-scaling results are not touched.

**The process pool uses 4 MiB pieces here, not its benchmark 64 MiB.** 64 MiB pieces would cut the
sample into about 12 tasks, too few for 32 workers. With 4 MiB pieces the pool gets about 180
tasks. Smaller tasks change scheduling and load balance, so these profiles describe this
documented configuration; they do not reproduce the full-data scaling of the pool. The Parquet
copy of the sample is cut every 4 MB (`--chunk-mb 4`), which also gives Dask about 180 tasks
(the full-data Parquet has 64 MB parts). Polars processes keeps its 1,024-review slices (about
1,000 tasks) and Polars threads keeps its behaviour. Normal benchmark defaults are unchanged.

### 1. Prepare the inputs (once, outside Git)

From the repository folder on the cluster, with the environment active:

```bash
python -m src.make_sample --input ~/data/yelp/yelp_academic_dataset_review.json \
  --n 1000000 --seed 2026 --output ~/data/yelp/sample_1m.json
python -m src.to_parquet --input ~/data/yelp/sample_1m.json \
  --output-dir ~/data/yelp/sample_1m_parquet_4mb --chunk-mb 4 \
  --results ~/data/yelp/sample_1m_conversion.csv
```

The sample is a seeded random draw over all line numbers, not the first million lines. The
campaign checks before any run that the JSON and the Parquet hold exactly the same 1,000,000
reviews in the same order (one SHA-256 over the four fields), and stops otherwise. It needs `strace`
on the node for the syscall mode.

### 2. Submit, follow and resume

```bash
sbatch jobs/profile_campaign.sbatch            # one job: 64 CPUs, 128 GB, at most 48 h
tail -f slurm-profile-campaign-<jobid>.out     # progress: [k/50] mode method workers
python scripts/validation/profile_campaign.py summary \
  --index results/final/profile_campaign/campaign_index.csv   # what is complete
```

Each run gets `2 x workers` Slurm CPUs (`srun --exact`), one computational thread per process
(Polars threads uses the requested number of threads), and runs alone. The job stops at the first
run that fails, does not validate, or misses a check below. To resume, submit the same command
again: combinations already `complete` in the index are skipped, the sample's reference is reused
(its path is kept in `~/scratch/profile_1m/reference.path`), and the new runs go to a new
`job<id>` folder, so nothing that succeeded is overwritten. Settings can be overridden at
submission, e.g. `WORKER_LIST="1 2" METHODS="dask" sbatch jobs/profile_campaign.sbatch`.

The cluster allows 64 CPUs per user, and a running JupyterHub server already holds 2 of them, so
the 64-CPU job waits until that server is stopped. To keep watching the runs from JupyterLab, the
campaign can be submitted in two consecutive parts that share one index:

```bash
first=$(WORKER_LIST="1 2 4 8 16" sbatch --parsable --cpus-per-task=32 jobs/profile_campaign.sbatch)
sbatch --dependency=afterany:$first jobs/profile_campaign.sbatch   # adds the 32-worker runs
```

The second job skips everything the first one completed and runs what is left (the 32-worker
runs) once the JupyterHub server is stopped. The two parts never run at the same time and use the
same node; the index gives the job ID of every run.

### 3. Where the results go

| Method | `OUT` |
|---|---|
| sequential | `results/sequential` |
| processes | `results/final/processes/sample` |
| dask | `results/final/dask/sample` |
| polars | `results/final/polars/sample` |
| polars_processes | `results/final/polars_processes/profile` |

Inside each `OUT`: `profiles/<python|syscalls>/job<id>/<method>_w<workers>_rep1/` (the stage
profiles, with the same file names as before), `profiles/<mode>/job<id>/<method>_w<workers>_rep1_time_v.txt`
(whole-invocation `/usr/bin/time -v`, followed by the runner's stderr), and
`slurm_logs/profile-campaign-<job>-<mode>-<method>_w<workers>_rep1.out` (stdout, including
`VALIDATION PASS` and the step ID). Sentiment tables stay outside Git in
`~/scratch/profile_1m/tables_<mode>/`; the reference in `~/scratch/profile_1m/reference_tables/`.

`results/final/profile_campaign/` holds the campaign index and its provenance:

- `campaign_index.csv`: one row per run with mode, method, workers, sample size, status,
  validation, task setting, start method, number of tasks, active workers, reviews recorded,
  `polarity_scores` calls (Python mode), number of individual worker profiles, wall-clock time and
  peak memory from `time -v`, and the exact paths of the profile folder, `workers.csv`,
  `tasks.csv`, `time -v` report and log, with any failure or warning.
- `inputs.json` (sizes and checksums of both inputs), `tasks.json` (tasks per method),
  `job<id>.environment.txt` (commit, settings, Python and package versions) and
  `job<id>.campaign.sbatch` (the exact submitted script).

### 4. What every profiled run records

- `workers.csv`, one row per worker: `worker_pid`, `thread_id`, `batches`, `n_reviews`,
  `read_worker_s`, `score_worker_s`, `aggregate_worker_s`, `busy_worker_s`, `cpu_worker_s`,
  `first_start_epoch_s`, `last_end_epoch_s`. `tasks.csv`: one row per task with its start and end
  time, reviews, busy and CPU seconds. A value a runner cannot measure is written `NA` (for example
  the separate read and score times of a process-pool task, which overlap inside one streaming
  loop). Polars threads has no tasks: its `workers.csv` has one row per Polars thread that ran VADER.
- These are **worker-seconds**. Different workers overlap in time, so their sum is never the
  elapsed time of the run; the elapsed stages stay in the driver profiles (`startup`, `compute`,
  `table`, `write`).
- Python mode keeps each worker's own profiles (`worker-<pid>-score.prof`, and
  `worker-t<thread>-score.prof` for Polars threads) besides the combined `read`/`score` profiles.

A run is `complete` in the index only if it exited 0, validated against the reference, has every
stage profile, a `workers.csv` whose reviews add up to exactly 1,000,000 (parallel methods), and,
in Python mode, a `score.prof` with exactly one `polarity_scores` call per review. Warnings (fewer
active workers than requested, stderr warnings in the `time -v` file) are kept in the index.

### 5. Two corrections to earlier profiles

- **Polars threads.** Before this campaign its Python profile recorded only the main thread
  waiting for Polars: under Python 3.11, cProfile sees only the thread that enabled it, and
  Polars calls VADER from its own threads (the 10k profile had no `polarity_scores` at all). In
  profiled runs the callbacks are now wrapped so that each Polars thread has its own profiler
  (`ThreadProfiles` in `src/timing.py`), saved and combined like worker profiles. Normal runs are
  unchanged.
- **The 10,027 `polarity_scores` calls of the Dask profile for 10,000 reviews.** That profile
  was run under Python 3.12, where cProfile records every thread of the process. A Dask worker
  also runs its event-loop thread, so the communication thread's calls interleave with the task
  thread inside one profiler, which breaks the call stack (some calls even appear with `poll` as
  their caller). It is an artefact of the profiler, not reviews scored twice: the outputs
  validated, and the same profile under Python 3.11 counts exactly 10,000 calls. The campaign
  uses the cluster's Python 3.11 environment and checks the count of every run.

The process-pool profile of 7 December used `spawn` because, under Python 3.12, `fork` copies the
driver's active profiler into the workers ("Another profiling tool is already active"). Under the
Python 3.11 environment `fork` profiles correctly (checked: exactly one `polarity_scores` call per
review), so the campaign keeps the benchmark's `fork`.

### 6. Copy the results into the repository

The campaign writes inside the clone it was submitted from. After `summary` reports
`CAMPAIGN COMPLETE`, commit the new `job<id>` folders, their `slurm_logs` and
`results/final/profile_campaign/` (profile files are small; tables and inputs stay outside Git).

## Choosing the sample size

A profile says how the time is shared between functions. That share is close to
a mean over reviews, so a random sample can estimate it, as long as the sample
is random and large enough. Two conditions make a sample representative:

1. Every review has the same chance of being chosen, and the choice does not
   depend on what we measure. `src/make_sample.py` does this with a seeded
   random draw over all line numbers. The first N lines of the file would not
   do: nothing guarantees that the file is in random order.
2. The sample is large enough for the error of the mean to be small. For a
   relative error `E` at 95 % confidence, `n = (1.96 * CV / E)^2`, where `CV` is
   the standard deviation divided by the mean of the cost per review. Reviews
   differ a lot in length, and the cost of scoring grows with it, so `CV` is
   large and must be measured on the full file, not assumed.

`scripts/analysis/sample_representativeness.py` (run it with
`sbatch jobs/sample_size.sbatch`) does the calculation with the real reviews. It
fits the VADER time as a function of the number of words, gives every review an
estimated cost, computes `n` for errors of 1, 2 and 5 %, and checks the formula
by drawing many random samples of each size. It also compares the samples we
use with the full file (mean, Kolmogorov-Smirnov distance, stars) and shows what
the first N lines would give. The results are written to
`results/sample_size/representativeness.txt`.

What a sample does not tell us: absolute times grow with the number of reviews,
the number of system calls grows with the size of the file, and the peak memory
grows with the number of different (business, month) keys. Only shares and
per-review averages carry over from the sample to the full file.

### Result for this project

Criterion: the estimated cost per review must be within 1 % of the true mean, with 95 % confidence.

- Measured on the full file (6,990,280 reviews): mean 104.8 words, CV of the words 0.93, CV of the estimated cost 1.36. The cost model comes from 3,000 timed reviews: seconds = 7.89e-07 * words^1.27 (R^2 = 0.93).
- Required sample size: 71,524 reviews for 1 % (33,554 if the cost were proportional to the words), 17,881 for 2 % and 2,861 for 5 %. Each run fits the cost model again on 3,000 other random reviews, so these numbers change by about 1 % between runs; the saved run is `results/sample_size/representativeness.txt`.
- Simulation with 300 random samples per size: n = 10,000 gives +/- 2.71 %, n = 50,000 gives +/- 1.16 % and n = 100,000 gives +/- 0.77 %. The bias is below 0.1 % from n = 2,000 on.
- Chosen: `DATASET=profile`, 100,000 reviews (random, seed 42), margin about 0.8 %. The 10k sample (`DATASET=sample`) stays for debugging: it is representative but only precise to about +/- 2.7 %.
- Comparison with the full file for `sample_100k.json`: z of the mean words = -1.69, KS = 0.0037 (limit 0.0043), stars worst gap = 0.55. All three are consistent with a random sample.
- The first lines of the file are not a random sample: first 10,000 lines give z = -3.63, KS = 0.0160 (limit 0.0136), stars gap 6.39. This is why the sample is drawn at random and not with `head`.

Reproduce: `SAMPLES="$HOME/data/yelp/sample_10k.json $HOME/data/yelp/sample_100k.json" OUT=results/sample_size sbatch jobs/sample_size.sbatch`
