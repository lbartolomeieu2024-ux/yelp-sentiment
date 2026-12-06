# Parallel Sentiment Analysis of Yelp Business Reviews

Operating Systems and Parallel Computing group project at IE University.
The project scores Yelp reviews with VADER and produces sentiment summaries
for each business and month. Sequential, process-pool, Dask and Polars runners
use the same arguments, timing structure and output validation.

The shared runners, validation, profiling and comparison workflows are implemented.
Saved cluster measurements are organised by approach under `results/final/`:
`processes/`, `dask/`, `polars/`, and the shared `weak/` experiment. See the
[results index](results/final/README.md) for selected jobs, pending reruns and
the common folder layout. Extra handover material is retained in `extra/`.

## Setup and inputs

Use Linux or WSL on Windows (shared CSV writing uses Linux file locks).
From the repository folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Data is outside Git. On the cluster the shared job defaults to:

| Mode | Sequential / processes | Dask / Polars |
|---|---|---|
| Full, default | `~/data/yelp/yelp_academic_dataset_review.json` | `~/data/yelp/parquet_64/` |
| `DATASET=sample` | `~/data/yelp/sample_10k.json` | `~/data/yelp/sample_10k_parquet/` |

JSON and Parquet must contain the same reviews. The prepared sample contains
10,000 reviews; it is useful for local debugging, not final speedup claims.
Input preparation and conversion are outside benchmark timings. Custom paths
can be supplied through `INPUT_JSON` and `INPUT_PARQUET`. Leave `N_REVIEWS`
unset to process the entire selected input.

## Cluster workflow: baseline and strong scaling

Run commands from the repository folder on the cluster. First create the
sequential correctness reference:

```bash
bash jobs/baseline_sequential.sh
```

Wait for completion. Find `output=` in its Slurm log, then use that actual CSV:

```bash
export REFERENCE_TABLE="/actual/path/from/the/log/sequential_w1_rep1.csv"
REPS=1-5 bash jobs/baseline_sequential.sh
WORKER_LIST="1 2 4 8 16 32" bash jobs/submit_all.sh
```

These commands submit five sequential measurements with one worker, plus five measurements
for each parallel method at 1, 2, 4, 8, 16 and 32 workers. All use `jobs/run.sbatch`.
The correctness reference can be a single run; the timing baseline needs five.
Submission does not guarantee all jobs finish successfully: inspect their logs.

For a sample experiment, set `export DATASET=sample` before creating its reference
and before submission. Never use a sample reference to validate full data.
To submit only one method or a smaller worker range:

```bash
OUT=results/final/polars VERSIONS=polars WORKER_LIST="1 2 4" bash jobs/submit_all.sh
```

After the jobs finish, build the comparison table and runtime/speedup plots:

```bash
python scripts/analysis/strong_scaling_all.py
# For one approach and its saved sequential baseline:
python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars
# For sample results instead:
python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars/sample
```

Strong scaling keeps the reviews fixed and increases workers. The analysis reads
saved results; it never reruns scoring. It selects the latest submission per
configuration and reports median, minimum, maximum and repetition count. Missing
repetitions are flagged, not filled from older submissions. Speedup is the
sequential median divided by the parallel median. Jobs with no saved timing CSV
cannot be detected by the analysis; check failed-job logs. Use `--runs` with specific
file patterns to select historical jobs. See [comparison details](docs/comparison.md).

## Weak scaling

Weak scaling increases reviews with workers (default final experiment: 200,000
reviews per worker). Prepare the matching JSON/Parquet inputs once, then reuse them.
The preparation runs Python through Slurm to allocate resources; it does not
benchmark the sentiment runners.

```bash
FULL=$HOME/data/yelp/yelp_academic_dataset_review.json DATA=$HOME/data/yelp/weak \
  OUT=results/final/weak N_PER_WORKER=200000 sbatch jobs/make_weak_inputs.sbatch
```

After preparation, create sequential references for each input size and store
them as `sequential_n<reviews>.csv` in a reference directory. The reference runs
use `baseline_sequential.sh` with `INPUT_JSON` pointing to each prepared JSON.
Then submit the weak experiment and, after completion, analyze it:

```bash
DATA=$HOME/data/yelp/weak OUT_ROOT=results/final/weak N_PER_WORKER=200000 \
  REFERENCE_DIR=/actual/path/to/references bash jobs/submit_weak.sh
python scripts/analysis/weak_scaling_comparison.py
```

The weak launcher submits what fits its queue limit; rerun it to submit remaining
configurations. See [weak-scaling inputs, queue settings and metrics](docs/weak_scaling.md).

## Outputs, correctness and profiling

```text
results/final/
  timings/job<id>/<version>_w<workers>_rep<rep>.csv
  profiles/python/job<id>/<version>_w<workers>_rep<rep>/
  profiles/syscalls/job<id>/<version>_w<workers>_rep<rep>/
  summaries/strong_scaling_table.csv
  summaries/strong_scaling_plot.png
```

Sample runs use `results/final/sample/`; weak runs use
`results/final/weak/n<reviews>/`. Sentiment summary CSVs remain outside Git at
`~/scratch/yelp_tables/job<id>/` (override with `TABLE_ROOT`). Their paths appear
in the Slurm log. Old saved files are not moved automatically.

Every candidate runner calls `src/validation.py` after writing its summary.
It matches business/month groups to the sequential reference, checks counts and
shares exactly, and allows only tiny differences in mean sentiment. Validation
failure prevents a timing row from being recorded. Callers must select a reference
for the same reviews; matching review counts alone cannot prove input identity.

To profile a single method instead of collecting benchmark timings:

```bash
# Choose one mode:
VERSIONS=dask WORKER_LIST=4 REPS=1 EXTRA="--profile python" bash jobs/submit_all.sh
VERSIONS=dask WORKER_LIST=4 REPS=1 EXTRA="--profile syscalls" bash jobs/submit_all.sh
```

Python mode uses cProfile for separate stage files. Syscall mode uses strace to
follow the driver, workers and threads, assigning calls to marked stages and
writing a CSV summary per stage. Choose one mode per run. Syscall mode requires
Linux/WSL and strace (`sudo apt install strace` on Ubuntu); tracing must be allowed
on the cluster. A bare `--profile` still selects Python for older commands.

Neither mode produces benchmark timing rows; both write and validate the sentiment
table. Syscall summaries show counts, errors and summed traced duration, not human
elapsed time. Warm-up, validation and other unmarked work are excluded. Tracing
adds substantial overhead, so start with the sample. `/usr/bin/time -v` separately
records whole-process resource statistics, including profiling overhead. Neither
mode explains individual Rust operations. See [profiling details](docs/profiling.md).

Timings use elapsed human time: startup is reported separately, and total elapsed
is compute + table + write. Synthetic warm-up is outside timing/profiling; worker
readiness is prepared before compute. Overlapping parallel reading/scoring are
not reported as invented elapsed subdivisions. Polars still calls Python VADER
once per review through `map_elements`; reading/grouping improvements do not
imply parallel VADER scoring. A future pandas/Polars comparison must run both
in the same job, on the same node/CPUs, at least five times each.

## Local checks and optional diagnostics

Copy the matching 10k JSON and Parquet inputs locally and use the same runners:

```bash
python scripts/run_sequential.py --input /path/sample_10k.json \
  --output /tmp/yelp_reference.csv --results /tmp/yelp_sequential.csv
python scripts/run_processes.py --input /path/sample_10k.json --workers 4 \
  --reference /tmp/yelp_reference.csv --output /tmp/yelp_processes.csv \
  --results /tmp/yelp_processes_timing.csv
python -m pytest -q
```

10k reviews are a reasonable debugging size for four cores, but Python VADER and
worker startup still take time. Small inputs help find parsing, scoring, grouping
and validation errors; they may miss full-data memory or cluster-specific issues.

- `scripts/validation/preflight_dask.py`: optional dependency, input and small-run
  checks before a cluster experiment; not called by benchmark jobs. See [Dask notes](docs/member_e_dask.md).
- `scripts/analysis/bench_merge.py`: synthetic benchmark comparing copying a merged
  table with updating it in place. It checks matching results, without reading
  Yelp reviews or running VADER. It is not part of strong/weak scaling.
- `scripts/run_template.py`: structure for adding another comparable runner.
- `scripts/old/` and `jobs/old/`: historical implementations, outside the current workflow.
