# Polars implementation (Member F)

## Purpose

This version answers the same question as the sequential baseline: how does
review sentiment change for each business and month? It uses the same VADER
scorer and classification functions, but uses Polars to read Parquet files and
group the results. The experiment compares execution time while requiring the
same analytical output.

Polars is a library for working with tables, called DataFrames. Its processing
engine is written in Rust and can use several CPU threads for supported table
operations. Its lazy interface lets us describe an operation before running it,
so it can avoid reading unnecessary columns and apply a requested row limit.
However, calling a Python function through Polars does not automatically make
that function parallel. VADER scoring and our shared classification functions
still run through Python; reading and grouping are the main native Polars work.

## Files and processing steps

- `scripts/run_polars.py`: command-line pipeline, timings, profiling, and output.
- `scripts/run_template.py`: shared runner structure.
- `src/run_common.py`: common arguments, thread limits, table writing and reporting.
- `src/timing.py`: shared timers.
- `jobs/run.sbatch` and `jobs/submit_all.sh`: shared cluster benchmark jobs.
- `src/validation.py`: compares saved summaries against a matching sequential reference.

The pipeline has five stages:

1. **Read:** `scan_parquet` selects `business_id`, `month`, `stars`, and `text`.
   `collect()` executes the reading plan and loads the selected reviews.
2. **Score:** call `score()` from `src/sentiment.py` for each review.
3. **Classify:** call `label()` from `src/sentiment.py` and `star_class()` from
   `src/aggregate.py`, then compare their labels to calculate agreement.
4. **Group:** Polars groups by business and month, adds counts and sentiment
   scores. Its counters are converted to the shared aggregate dictionary;
   `src.aggregate.to_table()` then calculates shares and means and sorts the rows.
5. **Write:** save the summary CSV and append a timing row using the shared
   `report()` from `src/run_common.py` (which uses `src/io_utils.py`).

The summary matches the baseline's columns:

```text
business_id, month, n_reviews, share_pos, share_neu, share_neg,
mean_compound, agreement
```

VADER is applied through Polars `map_elements`, calling the same Python scorer
once per review. There is no scoring-method argument. The results configuration
records `scoring=map_elements`.

## Local development in WSL

Run from the repository root with the Linux virtual environment active:

```bash
source "$HOME/.venvs/yelp-sentiment/bin/activate"

python scripts/run_polars.py \
  --input "$HOME/data/yelp/sample_10k_parquet" \
  --n-reviews 10000 \
  --workers 2 \
  --reference "$HOME/data/yelp/sequential_10k.csv" \
  --output "$HOME/data/yelp/polars_map_table.csv" \
  --results "$HOME/data/yelp/polars_local_timings.csv"
```

Reusing an output path replaces its previous summary; measurement rows are
appended. The version is `polars`, with `scoring=map_elements` in `config`.

`--workers` controls Polars threads, not VADER processes. The script sets
`POLARS_MAX_THREADS` before importing Polars. Omitting `--n-reviews` processes
all input rows. Input can be one Parquet file or a folder of `part-*.parquet`
files; those must represent the same reviews used by the baseline.

Add `--profile python` on a small input for separate `startup`, `compute`, `table`,
`write`, `read`, `score`, and `aggregate` profiles. They are saved under
`<output>.profiles/python/` and printed by own and cumulative time. Nested profiles
pause the parent: the compute profile shows orchestration, while reading,
scoring and grouping have their own profiles. Use a fresh output filename.
Imports before `main()`, warm-up and validation are outside these profiles.
Python profiling cannot expose individual operations inside Polars' Rust engine.
Profiled runs still save and validate their summary but log no benchmark row.

## Correctness checks

`src.validation.validate_table(reference_path, output_path)` reads saved summary
CSVs and compares rows by `(business_id, month)`, regardless of row order.
Every candidate runner requires `--reference` and checks that the file exists
before processing. After writing its summary it calls this validator outside
the timed stages, before logging a benchmark row. Failure stops the run and
no timing row is appended. The initial sequential run creates the reference;
further sequential runs can also supply `--reference`.
The reference must be from the sequential one-worker runner on the same reviews.
Weak-scaling sizes therefore need separate references. The validator never
creates review batches or reruns the sentiment pipelines.

Keys, review counts, sentiment shares and agreement must match exactly. Only
mean sentiment allows relative tolerance `1e-9` and absolute tolerance `1e-12`.
Missing, unexpected or duplicate groups, malformed rows and non-finite numbers
fail with `ValueError`. A successful comparison prints `VALIDATION PASS`.
Matching the reference establishes output equivalence, not VADER accuracy.

The earlier standalone comparator and synthetic pipeline equivalence tests have
been replaced by this saved-output comparison. `tests/test_validation.py`
checks the comparator with tiny saved CSV fixtures; it runs no review pipeline.
Dask preflight remains a separate Dask-specific tool.

## Cluster measurements

Use the shared job from the repository root. It expects the cluster environment
at `.venv/bin/python`. A small pilot with one repetition:

```bash
VERSIONS=polars WORKER_LIST=2 REPS=1 N_REVIEWS=2000 \
  INPUT_PARQUET="$HOME/data/yelp/parquet_64" OUT=results_test \
  REFERENCE_TABLE="$HOME/data/yelp/sequential_2000.csv" \
  bash jobs/submit_all.sh
```

For five repetitions, set `REPS=1-5`. Each submission gets its own job-ID folder.
Use a matching sequential reference generated first on the same number and
selection of reviews.
Each benchmark job saves `results/final/timings/job<id>/polars_w<workers>_rep<rep>.csv` when `OUT=results/final`.
Summary tables go to
`~/scratch/yelp_tables/job<array-job-id>/polars_w<workers>_rep<rep>.csv`; resource reports
go beside their timing CSVs; profiling runs use `$OUT/profiles/<python|syscalls>/job<id>/`. The shared job requests the `fortran` node, twice the
worker count in Slurm CPUs, and the same memory rule as the other versions.
The older `jobs/old/polars.sbatch` remains available, but the shared job is the
comparison setup. Run a memory pilot before full-data measurements.

For the later pandas-versus-Polars experiment, the teacher requires both
versions in the **same Slurm job, on the same node, with the same CPUs**, with
at least five repetitions of each. Separate submissions through `submit_all.sh`
do not satisfy the same-job requirement; that paired experiment still needs
its own job setup. Present where Polars helps in reading and grouping and where
Python VADER remains the bottleneck. Verify the previously cited 98% share
against the measurements rather than treating it as a fixed property.

## Timing boundaries and limitations

- Stage timers measure elapsed time, including waiting, not CPU time.
- The shared stages are `startup_s`, `compute_s`, `table_s`, and `write_s`.
  `elapsed_s = compute_s + table_s + write_s`; startup is reported separately.
  Shutdown and results-CSV logging are outside these stages, as in the template.
- `score_s` includes VADER and classification, matching the sequential runner's
  placement of classification. `aggregate_s` measures Polars grouping and the
  conversion to the shared counters. The sequential runner also updates its
  counters inside `score_s`, so compare total time as well as stage breakdowns.
- Polars `read_s`, `score_s`, and `aggregate_s` are stage wall times, not sums
  of work measured inside individual threads. `idle_s` is therefore `NaN`
  (unmeasured), not an estimate of real thread idle time. The shared reporter
  also leaves idle time unmeasured for the other current runners.
- `--cache warm|cold` records the launcher's label; it does not change the cache.
- `/usr/bin/time -v` additionally records whole-process elapsed time, CPU time,
  and peak memory. These include startup, untimed warm-up and output validation; the pipeline's
  `elapsed_s` excludes validation. Peak memory is for the complete process,
  including the saved reference loaded by the validator.
- Selected reviews are held in memory. Lazy queries do not make this version a
  streaming pipeline. Full-dataset peak memory has not been measured.
- Parquet conversion is performed beforehand and reported separately. Compare
  identical review subsets, compatible package versions, repeated runs on the
  same node, and documented cache conditions.
- Native Polars operations may improve, but Python VADER remains the main
  expected bottleneck. No cluster speedup claim has been established for this
  implementation. Cluster execution has not yet been verified.

Before every repetition, Polars runs `map_elements` scoring and grouping on the
same fixed synthetic examples used by the other runners. This warm-up happens
before engine startup and outside timers/profiles; it never reads the measured
Parquet input. Current benchmark configs include `timing=elapsed;warmup=synthetic`.

Use `--profile syscalls` instead for per-stage syscall summaries, including native threads, under `<output>.profiles/syscalls/`. This reports kernel interactions, not internal Rust function calls. Shared jobs separate modes under `$OUT/profiles/python/` and `$OUT/profiles/syscalls/`. See [profiling details](profiling.md).
