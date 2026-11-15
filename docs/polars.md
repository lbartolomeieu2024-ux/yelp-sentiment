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
- `jobs/polars.sbatch`: cluster resource request and measurement job.
- `tests/test_equivalence.py`: calls existing runners and compares saved outputs.

The pipeline has five stages:

1. **Read:** `scan_parquet` selects `business_id`, `month`, `stars`, and `text`.
   `collect()` executes the reading plan and loads the selected reviews.
2. **Score:** call `score()` from `src/sentiment.py` for each review.
3. **Classify:** call `label()` from `src/sentiment.py` and `star_class()` from
   `src/aggregate.py`, then compare their labels to calculate agreement.
4. **Group:** Polars groups by business and month, adds counts and sentiment
   scores, and calculates the final shares and means. Rows are sorted by key.
5. **Write:** save the summary CSV and append a timing row using the shared
   `append_result_row()` from `src/io_utils.py`.

The summary matches the baseline's columns:

```text
business_id, month, n_reviews, share_pos, share_neu, share_neg,
mean_compound, agreement
```

There are two scoring options. `--scoring map_elements` calls VADER through a
Polars expression. `--scoring batch` calls it in a Python loop over the loaded
texts and adds the resulting score column. Both score every review individually;
the batch option is not a process pool or a memory-bounded batch reader.

## Local development in WSL

Run from the repository root with the Linux virtual environment active:

```bash
source "$HOME/.venvs/yelp-sentiment/bin/activate"

python scripts/run_polars.py \
  --input "$HOME/data/yelp/sample_10k_parquet" \
  --n-reviews 10000 \
  --workers 2 \
  --scoring map_elements \
  --output "$HOME/data/yelp/polars_map_table.csv" \
  --results "$HOME/data/yelp/polars_local_timings.csv"
```

To compare the other scoring method, repeat with `--scoring batch` and a different
`--output` filename. Reusing an output path replaces its previous summary;
measurement rows are appended. The version column distinguishes
`polars_map_elements` from `polars_batch`.

`--workers` controls Polars threads, not VADER processes. The script sets
`POLARS_MAX_THREADS` before importing Polars. Omitting `--n-reviews` processes
all input rows. Input can be one Parquet file or a folder of `part-*.parquet`
files; those must represent the same reviews used by the baseline.

Add `--profile` on a small input to print the top functions by call count, own
time, and cumulative time. It profiles reading through summary writing, but
excludes imports, argument parsing, and measurement logging. It cannot show
individual operations inside Polars' Rust engine. Profiling adds overhead, so
profiled runs do not append timing rows. They still write the summary table.

## Correctness checks

```bash
python -m pytest tests/test_equivalence.py -v
python -m pytest tests/ -v
```

The test prepares 10,000 seeded synthetic reviews with the existing generator
and Parquet converter. It calls the actual sequential and Polars scripts using
`subprocess`; it does not reimplement their calculations. Each Polars scoring
method is checked with one and two threads, on both the first 137 reviews and
all 10,000. Repeated business/month keys exercise aggregation across partitions.

The comparison requires matching columns and groups, exact review counts, and
exact sentiment/agreement shares. Because the summary contains shares rather
than raw class counts, the test compares those shares directly. Mean sentiment
allows relative tolerance `1e-9` and absolute tolerance `1e-12`, since changing
addition order can change the last decimal digits. Duplicate groups and
non-finite results fail. Different CSV row order is accepted.

The `RUNNERS` list is the extension point for additional scripts and CLI options.
Processes and Dask are not currently included. Their additional output files
must also be directed into the test's temporary directory when adding them.
`assert_equivalent(reference_path, candidate_path)` can compare previously saved
summary CSVs too. Tests keep their generated data and results in temporary folders.

Validation completed locally: 16 equivalence/comparison checks and 39 existing
tests passed in WSL. This establishes consistency with the baseline, not VADER's
accuracy or cluster performance. Worker completion order is not yet tested by
this module; accepting reordered CSV rows is a different check.

## Cluster measurements

Run these commands on the cluster from the repository root, after installing
dependencies in a cluster environment. Replace the example input path:

```bash
INPUT="/path/to/sample_10k_parquet" OUT=results_test \
  sbatch --mem=4G --time=00:10:00 jobs/polars.sbatch
```

The current job file defaults to the `cpu` partition on `fortran`, one CPU,
16 GB RAM, three hours, and one repetition over at most 10,000 reviews. The
command above overrides memory, time, and result location for a small pilot.
The default environment is `~/yelp-venv`; set `VENV` to another cluster environment
if needed. The WSL environment is not available on the cluster.

For five sequential repetitions with four Polars threads:

```bash
INPUT="/path/to/sample_10k_parquet" OUT=results_test \
  sbatch --cpus-per-task=4 --mem=4G --time=00:10:00 \
  --array=1-5%1 jobs/polars.sbatch
```

Set `SCORING=batch` for the alternative method. To process a full dataset, point
`INPUT` at its Parquet files and set `N_REVIEWS=all`; first estimate memory and
runtime from a larger pilot. The current 16 GB request is not a verified full-data
requirement. Use `OUT=results` for final measurements only.

The job saves summary tables under `~/scratch/polars/`, timing rows under
`$OUT/polars.csv`, resource reports under `$OUT/profile/`, and Slurm logs in the
submission directory. Table/resource filenames include the method, thread count,
array job ID, and repetition to prevent different submissions overwriting them.
Normal measurements run without `cProfile`.

## Timing boundaries and limitations

- Stage timers measure elapsed time, including waiting, not CPU time.
- Total includes reading, scoring, classification, grouping, and summary writing.
  It excludes import startup, directory setup, preview printing, and timing-CSV
  logging. Import startup is printed separately.
- In the shared timing CSV, `aggregate_s` combines classification and grouping.
  Writing time is printed separately and included in total.
- The sequential script includes classification and counter updates in `score_s`,
  so stage labels are not directly equivalent. Explain those boundaries when
  comparing stages; compare total runtimes under comparable conditions.
- `/usr/bin/time -v` additionally records whole-process elapsed time, CPU time,
  and peak memory. Its elapsed time includes startup.
- Selected reviews are held in memory. Lazy queries do not make this version a
  streaming pipeline. Full-dataset peak memory has not been measured.
- Parquet conversion is performed beforehand and reported separately. Compare
  identical review subsets, compatible package versions, repeated runs on the
  same node, and documented cache conditions.
- Native Polars operations may improve, but Python VADER remains the main
  expected bottleneck. No cluster speedup claim has been established for this
  implementation. Cluster execution has not yet been verified.
