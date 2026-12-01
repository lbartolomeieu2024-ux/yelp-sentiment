# Member E — Dask implementation and cluster handoff

This update uses B's template from the supplied Yelp ZIP. It adds the Dask runner,
correctness tests and this guide. The only dependency change is requesting
`dask[dataframe,distributed]`, because LocalCluster needs distributed. Shared
helpers, job scripts, other members' code and historical results are unchanged.
No GitHub pull request has been opened or merged.

## How it works

One Parquet file becomes one Dask task. Each worker is a process with one execution
thread, reads batches of 4,096 rows, and uses the shared VADER/aggregation code.
The driver receives counters and merges them with A's `merge_into`, releasing
completed worker results. Only the driver's private dictionary is mutated;
Dask task inputs are not modified. The final table uses B's writer and reporter.
Argument parsing is inside main for safe imports by spawned processes and tests.

| Timing field | Meaning here |
|---|---|
| read_s | Worker opening, decoding and iterating through Parquet, summed over tasks. |
| score_s | Shared process_batch work excluding reads, including classification and counter updates, matching sequential. |
| aggregate_s | Zero because these updates are already counted in score_s. |
| merge_s | Driver time inside merge_into; included in compute_s. |
| compute_s | Wall time for planning, scheduling, reading, scoring, transfer, waiting and merging. |
| idle_s | Shared estimate: workers × compute_s − worker read/score/aggregate times. It includes uninstrumented overhead, not just directly measured CPU idleness. |
| elapsed_s | compute_s + table_s + write_s. Imports and cluster creation are startup; shutdown is excluded, as in the template. |

Worker times are summed and may exceed wall time. Do not add them to compute_s.
Driver metadata planning is inside compute_s but outside worker read_s. Worker
scoring imports are warmed during startup. Group counts/shares should match;
mean scores allow negligible floating-point summation differences.

## 1. Install and test on the cluster

From the updated project root:

```bash
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pytest tests/test_dask.py tests/test_timing.py -q
.venv/bin/python -m pytest tests/ -q
```

The new tests cover prefix limits across files and row groups, different worker
counts, comparison against shared scoring, the results schema and timing fields.
Skipped Dask tests are not evidence that Dask works: install dependencies first.
See VALIDATION.md at the package root for exactly what ran locally.

## 2. Shared-job pilot using the same 10k reviews

Create a NEW Parquet folder from the matching 10k JSON. Reusing a folder containing
old parts would mix datasets. Create the results directory before conversion:

```bash
mkdir -p results_test
.venv/bin/python -m src.to_parquet \
  --input "$HOME/data/yelp/sample_10k.json" \
  --output-dir "$HOME/scratch/dask_pilot_parquet" --chunk-mb 1 \
  --results results_test/dask_conversion.csv

INPUT_JSON="$HOME/data/yelp/sample_10k.json" \
VERSIONS=sequential WORKER_LIST=1 REPS=1 N_REVIEWS=10000 \
OUT=results_test/dask_reference bash jobs/submit_all.sh
```

Wait for that sequential job to finish. Use its printed output path as the
reference for the candidate (replace `<sequential-array-id>` below):

```bash
REFERENCE_TABLE="$HOME/scratch/yelp_tables/job<sequential-array-id>/sequential_w1_rep1.csv" \
INPUT_PARQUET="$HOME/scratch/dask_pilot_parquet" \
VERSIONS=dask WORKER_LIST=2 REPS=1 N_REVIEWS=10000 \
OUT=results_test/dask_pilot EXTRA="--batch-rows 4096" bash jobs/submit_all.sh
```

The Dask runner compares its saved table against this reference automatically,
outside the timers, before recording a benchmark row. Dask preflight remains
its own readiness check and is not replaced by the shared table validator.

Confirm the processed row count, nonempty timing fields and 4 Slurm CPUs for 2
workers. The shared job is the one to use; do not use the earlier standalone
Dask job that equated CPU count with worker count. A tiny pilot tests correctness,
not full-data performance. B's writer needs nonempty input; empty selections fail
with a clear error. --n-reviews is an exact sorted prefix, capped by available rows.

## 3. Partition size and settings for A/B

Start with:

```bash
export EXTRA_dask="--batch-rows 4096"
export PARTS_PER_WORKER=4
```

These are INITIAL settings, not a measured optimum. Four files per worker gives
about 50,000 reviews per task at 200,000 reviews per worker (actual byte-based
splits vary). At 32 workers, 64–128 files gives 2–4 tasks per worker. Ten files
cannot keep 32 workers busy. The 4,096-row decoding batch does not create more
Dask tasks: one FILE is still one task.

Compare 2, 4 and 8 parts per worker on the same seeded dataset and worker count,
with separate input folders and five repetitions. Keep resources and cache policy
fixed. Select using median elapsed_s, variability, peak memory, merge_s and idle_s.
More parts offer scheduling flexibility but add overhead. Ask A/B which partition
count they used in their existing weak inputs; changing PARTS_PER_WORKER AFTER
creation does not repartition them. Creation/submission stays with A/B.

Under Slurm, worker memory defaults to 75% of allocated node memory divided by
workers, leaving 25% for the driver, scheduler and nannies. --memory-limit can
override it after a pilot. The driver holds the final counters, so full-data
memory must still be measured.

## 4. Strong scaling — A/B as the single submitter

First confirm the full-data Parquet input has all 6,990,280 rows and enough files.
Use the SAME folder at each worker count. Submit one five-repetition array at a
time, after other group jobs have drained, to respect the eight-job queue limit:

```bash
# Repeat for W=2,4,8,16,32; wait for each array to finish before the next.
W=2
INPUT_PARQUET="$HOME/data/yelp/parquet_64" \
OUT=results/final VERSIONS=dask WORKER_LIST="$W" REPS=1-5 \
EXTRA="--batch-rows 4096" bash jobs/submit_all.sh
```

The shared job requests 2 × W hardware-thread CPUs, hence 64 CPUs for 32 workers.
Record workers from --workers, not SLURM_CPUS_PER_TASK. Cache is only a label;
--cache does not warm or clear the page cache.

## 5. Weak scaling — A/B submit after input creation

After seeded inputs exist at 200,000 reviews per worker:

```bash
DATA="$HOME/data/yelp/weak" OUT_ROOT=results/final/weak \
N_PER_WORKER=200000 EXTRA_dask="--batch-rows 4096" \
VERSIONS=dask bash jobs/submit_weak.sh
```

A/B should incorporate those settings into the combined run for all versions.
The shared weak launcher respects queue capacity and resumes accepted submissions.
Use the agreed sequential T(1,n) baseline and efficiency T(1,n)/T(p,p*n), n=200,000,
with five repetitions and A/B's plots. No local timing substitutes for these runs.

## Short handoff message

My Dask runner now follows b-template and uses the shared timing and results
schema, one thread per worker, and merge_into in the driver. Initial settings are
EXTRA_dask="--batch-rows 4096" and PARTS_PER_WORKER=4. The partition count still
needs a controlled cluster comparison. Please use the shared job for the 10k
pilot and final 2–32-worker runs, with five repetitions, and confirm that I can
read the full review file and B's re-split Parquet folder.

References: [Dask task best practices](https://docs.dask.org/en/stable/delayed-best-practices.html)
and [LocalCluster](https://distributed.dask.org/en/stable/api.html#distributed.LocalCluster).


## Continuation update — safeguards and one preflight command

The runner now refuses to append to a CSV whose header differs from B's current
RESULT_COLUMNS. Use a new results file when old pilot columns differ. It also
bounds outstanding tasks to twice the worker count by default; override with
--max-in-flight only for a controlled comparison. Its config field records this
setting. This limits queued partial results, not the final counter dictionary.

New Member E files are src/dask_checks.py, scripts/validation/preflight_dask.py,
tests/test_dask_checks.py and tests/test_dask_preflight.py. The checks are separate
from src/run_common.py and src/io_utils.py; those shared files remain unchanged.

Run the following ON the cluster, from the updated project root inside a CPU
allocation. It installs the required runtime and runs synthetic tests, checks
real Parquet row totals/columns, and compares the first 10k reviews with shared
sequential scoring. It does not submit jobs or write rows to results/final.

```bash
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/validation/preflight_dask.py \
  --input "$HOME/data/yelp/parquet_64" \
  --expected-reviews 6990280 --workers 2 --n-reviews 10000
```

Without --input, preflight runs only synthetic correctness tests. A failed check
returns nonzero. A missing dependency is reported as BLOCKED. The pilot comparison
reads the same Parquet prefix in both implementations; this complements the
JSON-versus-Parquet comparison described above, rather than proving conversion
correctness by itself.

For the dependency-free checks alone:

```bash
python -m pytest tests/test_dask_checks.py tests/test_dask_preflight.py -q
```

These cover the actual helper and CSV-comparison code using simulated external
metadata/scheduler boundaries. They do not run Dask, VADER or real Parquet reads.

## Current timing and profiling protocol

The shared lifecycle performs untimed synthetic warm-up before engine creation
and again in every Dask worker before timed compute. `--profile python` produces
separate driver-stage and worker reading/scoring profiles beside the output
without recording benchmark timing rows. Parallel read/score/aggregate elapsed
subdivisions and idle time are `NaN`: worker durations are not summed into them.
Default scheduling/memory config fields describe policies that remain stable
across worker counts; the effective limits are printed outside timed compute.
See `docs/how_to_add_a_version.md` for the common protocol and profile layout.

`--profile syscalls` selects per-stage system-call tracing instead. Worker-local read/score markers override the driver stage; scheduler/background calls use the active driver stage. Reports are separated under `profiles/python/` and `profiles/syscalls/` by shared jobs. See [profiling details](profiling.md).
