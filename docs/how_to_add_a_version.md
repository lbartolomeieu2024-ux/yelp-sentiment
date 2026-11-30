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
   (default: all), `--workers`, `--output`, `--results`, `--repetition`, `--cache`.
2. **Section 2, threads**: `set_threads(1)` for pure Python. Polars uses `args.workers`.
3. **Section 3, imports**: import your engine here. The time is measured as `IMPORT_S`.
4. **Section 4, the engine**, three functions:
   - `start_engine(args)`: start the pool or cluster; return it (or None). Counted as `startup_s`.
   - `run_engine(engine, args)`: read, score and aggregate. Return `(agg, stats)`.
     `agg` has the same structure as the result of `process_batch`. `stats` must contain
     `n_reviews`; add `read_s`, `score_s`, `aggregate_s` and `merge_s` when you can measure them
     (summed over workers). Missing values stay empty in the CSV.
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
| `read_s`, `score_s`, `aggregate_s` | work summed over all workers |
| `idle_s` | `workers x compute_s - (read_s + score_s + aggregate_s)` |

`--cache warm|cold` is only a label: whoever launches the run says whether the input file was
already in the page cache. Input: JSON for sequential and processes, the folder
`~/data/yelp/parquet_64/` (80 parts) for Dask and Polars.

## 4. Test it

On 2,000 reviews, the table must be identical to the sequential one:

    python scripts/run_sequential.py --input ~/data/yelp/sample_10k.json --n-reviews 2000 --output /tmp/seq.csv --results /tmp/r.csv
    python scripts/run_<name>.py --input ~/data/yelp/sample_10k.json --n-reviews 2000 --workers 2 --output /tmp/new.csv --results /tmp/r.csv
    python scripts/validation/compare_tables.py /tmp/seq.csv /tmp/new.csv

Then run it through the shared job (results go to `results_test/`, not committed):

    VERSIONS=<name> WORKER_LIST=2 REPS=1 N_REVIEWS=2000 bash jobs/submit_all.sh

Check that the row in `results_test/runs.csv` has your version name, `cpus` = 2 x workers and
the stage times filled in.

## 5. Real runs

A and B submit the real runs (one submitter, 64-CPU group limit):
`OUT=results/final bash jobs/submit_all.sh`. Each version gets the same jobs: 2, 4, 8, 16 and
32 workers, 5 repetitions. Slurm CPUs are hardware threads, so a job with W workers asks for
2 x W CPUs. Results are appended to `results/final/runs.csv`.
