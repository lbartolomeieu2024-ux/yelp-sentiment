# How to add a version to the comparison

Every version (sequential, processes, Dask, Polars) is a copy of `scripts/run_template.py`.
The template parses the same arguments, times the same stages and writes the same CSV rows,
so the versions are directly comparable. Only the **engine** (section 4) is yours.

## 1. Start from the template

    cp scripts/run_template.py scripts/run_<name>.py

Set `VERSION = "<name>"` (processes, dask, polars...). The job script runs
`scripts/run_${VERSION}.py`, so the file name must match.

Do not edit `src/run_common.py` or `src/io_utils.py`. If you need a change there, ask A or B.

## 2. What you change

1. **Section 1, `add_options(parser)`**: add options only your version has
   (for example `--batch-size`). The common ones already exist: `--input`, `--n-reviews`
   (default: all), `--workers`, `--output`, `--results`, `--reference`, `--repetition`, `--cache`, `--profile`.
2. **Section 2, threads**: `set_threads(1)` for pure Python. Polars uses `args.workers`.
3. **Section 3, imports**: import your engine here. The time is measured as `IMPORT_S`.
4. **Section 4, the engine**, four functions:
   - `start_engine(args)`: start the pool or cluster; return it (or None). Counted as `startup_s`.
   - `warm_engine(engine, args)`: prepare every worker outside timers/profiles.
   - `run_engine(engine, args, profiles=None)`: read, score and aggregate. Return `(agg, stats)`.
     `agg` has the same structure as the result of `process_batch`. `stats` must contain
     `n_reviews`; add `read_s`, `score_s`, `aggregate_s` and `merge_s` when you can measure them
     as elapsed times only where separately measurable. Overlapping parallel
     read/score/aggregate stages remain `NaN`; do not sum worker durations.
   - `stop_engine(engine)`: shut it down.
5. **`config`** in `main()`: a short text with your own settings, for example
   `"batch_size=67108864"`. This is also where `batch_size` goes; it has no column of its own.

Do not change `main()` otherwise. It is identical in all versions.

## 3. Stages that are timed

| Column | Meaning |
|---|---|
| `startup_s` | imports + pool/cluster start. Not part of `elapsed_s`. |
| `compute_s` | `run_engine`: read + score + aggregate + merge |
| `merge_s` | merging the partial results (part of `compute_s`) |
| `table_s`, `write_s` | build the final table and write it (common code in `main`) |
| `elapsed_s` | `compute_s + table_s + write_s` |
| `read_s`, `score_s`, `aggregate_s` | available elapsed breakdowns; NaN for overlapping parallel stages |
| `idle_s` | NaN: elapsed stages do not measure worker/thread idle time |

`--cache warm|cold` is only a label: whoever launches the run says whether the input file was
already in the page cache. Input: JSON for sequential and processes, the folder
`~/data/yelp/parquet_64/` (80 parts) for Dask and Polars.

## 4. Test it

On 2,000 reviews, the table must be identical to the sequential one:

    python scripts/run_sequential.py --input ~/data/yelp/sample_10k.json --n-reviews 2000 --output /tmp/seq.csv --results /tmp/r.csv
    python scripts/run_<name>.py --input <matching-JSON-or-Parquet-input> --n-reviews 2000 --workers 2 --output /tmp/new.csv --results /tmp/r.csv --reference /tmp/seq.csv

Then run it through the shared job (set `OUT=results_test` for this small pilot):

    OUT=results_test REFERENCE_TABLE=/path/to/sequential_2000.csv VERSIONS=<name> WORKER_LIST=2 REPS=1 N_REVIEWS=2000 bash jobs/submit_all.sh

Check that the timing row in `results_test/timings/job<id>/` has your version name, `cpus` = 2 x workers and
the stage times filled in.

## 5. Real runs

A and B submit the real runs (one submitter, 64-CPU group limit):
`REFERENCE_TABLE=/path/to/full_sequential.csv OUT=results/final bash jobs/submit_all.sh`. Each version gets the same jobs: 2, 4, 8, 16 and
32 workers, 5 repetitions. Slurm CPUs are hardware threads, so a job with W workers asks for
2 x W CPUs. Each job saves its own timing CSV in `results/final/timings/job<id>/`.

## Automatic output validation

All current runners and the template call `check_reference` before processing
and `validate_output` after writing, outside their timers. Candidate runs require
`--reference`; `src/validation.py` compares the saved table to that sequential
one-worker reference before any benchmark row is recorded. The initial
sequential run can omit the reference to create it. No review pipeline is rerun
by validation. Use the same reviews, not just the same number of reviews.

The shared job accepts `REFERENCE_TABLE` and forwards it to every runner.
Submit a sequential one-worker run first (`VERSIONS=sequential WORKER_LIST=1
REPS=1`), then use its printed output path as `REFERENCE_TABLE` for candidates.
Summary tables stay outside Git at
`~/scratch/yelp_tables/job<array-job-id>/<version>_w<workers>_rep<rep>.csv`.
`TABLE_ROOT` overrides the root. This same naming rule applies to all four
versions and keeps different submissions from overwriting each other.

## Untimed warm-up and optional stage profiles

Every repetition calls `warm_up()` on fixed synthetic examples before engine
creation. It does not read or cache the measured input. After engine creation,
`warm_engine()` makes all process/Dask workers ready, also outside timers and
profiles. Workers cannot be prepared before they exist. Process workers wait
at a gate during startup, then all perform warm-up and meet a readiness barrier;
Dask calls warm-up in every worker. Sequential and Polars use the same protocol,
with no separate child workers. Polars warms its native scoring/grouping path.
`startup_s` reports driver imports plus engine creation/launch; the additional
worker-readiness wait and warm-up are excluded, as is engine shutdown.

`--profile python` is available in every current runner. It writes stage files into
`<output>.profiles/python/` and prints the top functions. Use a fresh output path; an
existing profiles folder is not overwritten. Files include `startup.prof`,
`compute.prof`, `table.prof`, `write.prof`, plus available compute parts:
serial `read`/`score`, Polars `read`/`score`/`aggregate`, and parallel worker
`read`/`score` plus driver `merge`. Nested stages pause their parent's Python
profiler, so `compute.prof` is driver orchestration rather than a duplicate
of all nested profiles. Worker profiles combine Python call statistics across
workers, not human elapsed benchmark time. Imports that happen before `main()`
are reported in `startup_s` but are outside `startup.prof`.

`--profile syscalls` uses the same stage boundaries with strace instead, saving
per-stage syscall CSV summaries in `<output>.profiles/syscalls/`. The shared job
places either mode under `$OUT/profiles/<mode>/job<id>/<run>/`; `--profile-dir`
overrides the final run directory. See [profiling details](profiling.md).

Warm-up and output validation are not profiled. Profiling adds overhead, never
appends a benchmark timing row, and cannot expose individual operations inside
Polars' Rust engine. The output table is still written and validated. Whole-
process `/usr/bin/time` reports include warm-up and validation.

New benchmark configs carry `timing=elapsed;warmup=synthetic`; keep these runs
separate from earlier measurements made without this warm-up protocol.
Dask records `max_in_flight_per_worker=2` for its default scheduling policy and
`slurm_75pct_per_worker` for derived memory, keeping the config stable across
worker counts. Explicit overrides remain distinct; effective values are logged.

## Full data or prepared sample

`submit_all.sh` defaults to `DATASET=full`, using the full JSON at
`~/data/yelp/yelp_academic_dataset_review.json` and its matching Parquet folder
`~/data/yelp/parquet_64/`. Every selected file is processed completely unless
`N_REVIEWS` is explicitly supplied. Timing rows go to `results/final/timings/job<id>/<version>_w<workers>_rep<rep>.csv`.

Use `DATASET=sample` to select `~/data/yelp/sample_10k.json` and its matching
`~/data/yelp/sample_10k_parquet/`. Sample timing rows go to
`results/final/sample/timings/job<id>/`. The Parquet sample must be prepared from that
exact JSON; it is not the full Parquet folder with an assumed matching prefix.
`INPUT_JSON`, `INPUT_PARQUET`, and `OUT` remain explicit overrides (also used by
weak scaling). Clear old exported overrides when switching back to defaults.
Always use a sequential reference for the same selected dataset and row limit.
The selected dataset/input/output are printed in the job log.
