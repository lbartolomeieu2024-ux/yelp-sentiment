# Stage profiling

Every current runner supports one profiling mode at a time:

```bash
# Cluster terminal, after exporting a matching REFERENCE_TABLE:
DATASET=sample VERSIONS=polars WORKER_LIST=4 REPS=1 \
  EXTRA="--profile python" bash jobs/submit_all.sh

DATASET=sample VERSIONS=polars WORKER_LIST=4 REPS=1 \
  EXTRA="--profile syscalls" bash jobs/submit_all.sh
```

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
