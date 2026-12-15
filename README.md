# Parallel Sentiment Analysis of Yelp Business Reviews

Operating Systems and Parallel Computing group project at IE University.

The project scores about 7 million Yelp reviews with the VADER sentiment model and
summarises the sentiment of each business month by month. The same computation is
implemented with the following execution models:

| Version | How the work is shared | Script |
|---|---|---|
| **Sequential** | One process does everything (the baseline) | `scripts/run_sequential.py` |
| **Processes** | A pool of worker processes, each reading byte ranges of the JSON file | `scripts/run_processes.py` |
| **Dask** | A scheduler sends one Parquet file at a time to worker processes | `scripts/run_dask.py` |
| **Polars threads** | A table library with its own threads; VADER still runs in Python | `scripts/run_polars.py` |
| **Polars processes** | Independent processes read and score distinct Parquet batches, with one computational thread each | `scripts/run_polars_processes.py` |

All versions use the shared arguments, stage timers and output validation.
Strong scaling compares all five implementations on a fixed problem. Weak scaling
compares all five as the problem grows with the workers.

## Contents

1. [Quick start (under 5 minutes)](#quick-start-under-5-minutes)
2. [Main results](#main-results)
3. [How the pipeline works](#how-the-pipeline-works)
4. [Repository layout](#repository-layout)
5. [Setup and inputs](#setup-and-inputs)
6. [Cluster workflow: baseline and strong scaling](#cluster-workflow-baseline-and-strong-scaling)
7. [Weak scaling](#weak-scaling)
8. [Where the results are saved](#where-the-results-are-saved)
9. [Analysis notebook](#analysis-notebook)
10. [Correctness and validation](#correctness-and-validation)
11. [Profiling](#profiling)
12. [Local checks and optional diagnostics](#local-checks-and-optional-diagnostics)
13. [Documentation index](#documentation-index)
14. [Data and licence](#data-and-licence)
15. [Use of generative AI](#use-of-generative-ai)

## Quick start (under 5 minutes)

This runs all five versions on 20,000 synthetic reviews, so it needs no Yelp data, and checks
every parallel output against the sequential reference. It takes about 10 seconds on a laptop
and under a minute on the cluster (add the time to install the packages the first time). It is a
functional test, not a measurement: every timing in the report comes from the batch jobs
described in the sections below. Run it from the repository folder, in a Linux or WSL terminal
(on the cluster, the terminal of your JupyterLab session):

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

mkdir -p results_test
Q=$(mktemp -d results_test/quick.XXXXXX)
python -m src.make_synthetic --n 20000 --seed 1 --output $Q/reviews.json
python -m src.to_parquet --input $Q/reviews.json --output-dir $Q/reviews_parquet \
  --chunk-mb 1 --results $Q/conversion.csv
python scripts/run_sequential.py --input $Q/reviews.json \
  --output $Q/reference.csv --results $Q/timings.csv
python scripts/run_processes.py --input $Q/reviews.json --workers 2 \
  --reference $Q/reference.csv --output $Q/processes.csv --results $Q/timings.csv
for v in dask polars polars_processes; do
  python scripts/run_$v.py --input $Q/reviews_parquet --workers 2 \
    --reference $Q/reference.csv --output $Q/$v.csv --results $Q/timings.csv
done
python -m pytest -q
```

Expected output: `REFERENCE CREATED` for the sequential run, then `VALIDATION PASS` for
`processes`, `dask`, `polars` and `polars_processes`, and no failed test. The timing rows of
these runs are in `$Q/timings.csv`. Each quick start uses a fresh directory under the ignored
`results_test/` folder. The report experiments use the real data and the Slurm jobs described in
[Setup and inputs](#setup-and-inputs) and the sections after it.

## Main results

All measurements were taken on one cluster node (`fortran`) with the full dataset of
6,990,280 reviews.
The sequential reference takes **2,095.5 s** (about 35 minutes): the median of five repetitions
in job 44220, the newest sequential campaign (see the notebook, section 10). Every number is the
median of five repetitions, and every output was validated against the sequential result before
its timing was saved.

**Strong scaling** (fixed problem). Two speedups are reported. Against the **sequential run**:
S_seq(n) = T_seq / T(n), with T_seq = 2,095.5 s; this is the main comparison between versions.
Against the version's **own one-worker run**: S_own(n) = T(1) / T(n), which shows how each
version scales. The one-worker overhead, T(1) - T_seq, is reported separately. The table below
shows S_own (and the efficiency E_own = S_own / n).

| Workers | Processes: time (s) | Speedup | Efficiency | Dask: time (s) | Speedup | Efficiency | Polars threads: time (s) | Speedup |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,108.7 | 1.00 | 100.0 % | 2,202.8 | 1.00 | 100.0 % | 2,070.0 | 1.00 |
| 2 | 1,070.2 | 1.97 | 98.5 % | 1,204.0 | 1.83 | 91.5 % | 2,070.2 | 1.00 |
| 4 | 557.0 | 3.79 | 94.6 % | 626.6 | 3.52 | 87.9 % | 2,082.6 | 0.99 |
| 8 | 298.4 | 7.07 | 88.3 % | 310.2 | 7.10 | 88.8 % | 2,112.4 | 0.98 |
| 16 | 176.6 | 11.94 | 74.6 % | 175.8 | 12.53 | 78.3 % | 2,118.3 | 0.98 |
| 32 | 102.5 | 20.58 | 64.3 % | 103.3 | 21.32 | 66.6 % | 2,111.5 | 0.98 |

Polars processes (one thread per process) is not in this table: at 32 workers it takes 95.0 s,
a speedup of 21.91 against its own one-worker time (2,081.0 s) and an efficiency of 68.5 %.
For Polars threads, "workers" are threads.

Both speedups and the one-worker overhead at 32 workers (medians of five repetitions; the
notebook, sections 3 and 3.1, produces this table from the CSV files):

| Version | T(1) (s) | Overhead T(1) - T_seq | T(32) (s) | S_seq = T_seq / T(32) | S_own = T(1) / T(32) |
|---|---:|---:|---:|---:|---:|
| Processes | 2,108.7 | +13.2 s (+0.6 %) | 102.5 | 20.45 | 20.58 |
| Dask | 2,202.8 | +107.3 s (+5.1 %) | 103.3 | 20.28 | 21.32 |
| Polars processes | 2,081.0 | -14.5 s (-0.7 %) | 95.0 | 22.06 | 21.91 |
| Polars threads | 2,070.0 | -25.6 s (-1.2 %) | 2,111.5 | 0.99 | 0.98 |

A version whose one-worker run is slow (Dask) looks better in S_own than in S_seq; one whose
one-worker run is fast (Polars processes) looks worse. The one-worker times differ between
versions by up to about 6 %, so both speedups are shown. Each version was measured in its own
Slurm job on the same node, so the load of the node was not identical (see notebook, section 3.1).
The baselines of older campaigns (2,191.5 s, job 42614; 2,104.4 s, job 42442) differ from
the reference by up to about 5 %. See the notebook, section 10 ("Do the sequential baselines agree?").

**Weak scaling** (200,000 reviews per worker; efficiency = time with one worker / time with
`p` workers, 1 is ideal), at 32 workers: processes 0.64, Dask 0.65, Polars threads 0.03,
Polars processes 0.70.

**What the results show**

- **VADER is the bottleneck, and it runs in pure Python.** Python threads cannot score
  reviews in parallel (the global interpreter lock), so Polars, whose reading and grouping are
  fast but which calls Python VADER once per review, stays at about 0.98 to 1.00 times its own
  one-worker speed at any thread count. Processes, Dask and Polars processes use separate
  processes and scale.
- **Processes and Dask reach the same speed from 16 workers.** At 32 workers both are about 20
  times faster than their own one-worker run (about 64 % to 67 % efficiency). Dask is about 12 %
  slower than the pool at 2 and 4 workers. Polars processes reach 21.91 times at 32 workers.
- **Amdahl's law explains the ceiling.** Building and writing the final table (about 15 s,
  0.7 % of the sequential reference run) is done by one process, so no number of workers can
  exceed about 26 times at 32 workers.
- **The rest of the loss is workers waiting for each other.** At 32 workers the workers are
  idle 14 % (processes) and 18 % (Dask) of the compute stage. A control run with 96 tasks
  (three full rounds of 32) did not remove the waiting, and smaller tasks (16 MiB) reduced it
  from 19 % to 6.5 % (weak scaling, 32 workers): the cause is uneven task times, not empty
  slots in the last round.

The full explanation, with figures, is in the notebook (see
[Analysis notebook](#analysis-notebook)) and in the documents listed in the
[documentation index](#documentation-index).

## How the pipeline works

```text
reviews (JSON lines or Parquet)
   -> read in batches                          src/reader.py
   -> score each review with VADER             src/sentiment.py   (compound score in [-1, 1])
   -> count per (business, month)              src/aggregate.py   (six counters per key)
   -> merge the partial tables of the workers  src/aggregate.py   (counts and sums, never means)
   -> final table (shares and means)           src/aggregate.py   (to_table)
   -> check against the sequential result      src/validation.py
   -> write the CSV and the timing row         src/run_common.py, src/io_utils.py
```

- A review is **negative** when its VADER compound score is at most -0.05, **positive** when
  it is at least 0.05, and **neutral** otherwise.
- Each (business, month) keeps six counters: reviews, positive, neutral, negative, sum of
  compound scores, and how many times VADER agrees with the star rating. Counters add up
  across workers, which is why every version produces exactly the same table.
- The output has one row per (business, month) with `n_reviews`, `share_pos`, `share_neu`,
  `share_neg`, `mean_compound` and `agreement`.
- Every run times its stages: `startup` (outside the elapsed time), `compute` (read, score and
  merge as results arrive), `to_table` and `write`. The elapsed time is compute + table +
  write. Workers' idle time is measured for processes and Dask.

## Repository layout

```text
src/                  shared code: reading, scoring, aggregation, timing, validation, I/O
scripts/
  run_sequential.py   the five versions (plus run_template.py as a base for a new one)
  run_processes.py
  run_dask.py
  run_polars.py
  run_polars_processes.py
  analysis/           strong_scaling_all.py, strong_scaling_comparison.py,
                      weak_scaling_comparison.py, bench_merge.py,
                      sample_representativeness.py
  validation/         preflight_dask.py (optional checks before a Dask experiment)
jobs/                 Slurm scripts: run.sbatch (shared job), submit_all.sh, submit_weak.sh,
                      baseline_sequential.sh, make_weak_inputs.sbatch,
                      polars_campaign.sbatch, sample_size.sbatch
tests/                unit tests of the shared code and of the analysis and validation tools
docs/                 design notes, per-version documents and workflow guides
notebooks/            analysis notebook that rebuilds every table and figure from the results
results/final/        saved measurements, grouped by approach (see below)
```

## Setup and inputs

Use Linux or WSL on Windows (the shared CSV writing uses Linux file locks). From the
repository folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

On the cluster the environment is built with the default `python3` (3.11.4 when this README
was tested; `python --version` inside the activated environment shows it). Do not build it
with the cluster's `python3.12`: it is a beta (3.12.0b2) and `pyarrow` cannot be imported under
it. VADER scores are sums of floating point numbers, so a sequential reference and the
parallel runs validated against it must be produced with the same Python version. The saved
Dask campaign in `results/final/dask/` was run under Python 3.12.15, in its own
environment (see [its report](docs/dask_results_report.ipynb)).

Data is outside Git. On the cluster the shared job defaults to:

| Mode | Sequential / processes | Dask / Polars |
|---|---|---|
| Full, default | `~/data/yelp/yelp_academic_dataset_review.json` | `~/data/yelp/parquet_64/` |
| `DATASET=sample` | `~/data/yelp/sample_10k.json` | `~/data/yelp/sample_10k_parquet/` |
| `DATASET=profile` | `~/data/yelp/sample_100k.json` | `~/data/yelp/sample_100k_parquet/` |

JSON and Parquet must contain the same reviews. The prepared sample contains 10,000
reviews; it is useful for local debugging, not for final speedup claims. `DATASET=profile` is a 100,000-review random sample used only to profile (size justified in `docs/profiling.md`). Input preparation and
conversion are outside benchmark timings. Custom paths can be supplied through `INPUT_JSON`
and `INPUT_PARQUET`. Leave `N_REVIEWS` unset to process the entire selected input.

**Preparing the inputs.** Download the Yelp Open Dataset and place
`yelp_academic_dataset_review.json` (6,990,280 reviews) in `~/data/yelp/`. The other inputs
are made from it with the environment active, from the repository folder, and also stay outside
Git:

```bash
# 10,000-review sample, as JSON and as Parquet (used with DATASET=sample)
python -m src.make_sample --input ~/data/yelp/yelp_academic_dataset_review.json \
  --n 10000 --seed 42 --output ~/data/yelp/sample_10k.json
python -m src.to_parquet --input ~/data/yelp/sample_10k.json \
  --output-dir ~/data/yelp/sample_10k_parquet --chunk-mb 1 --results /tmp/conversion_sample.csv

# Full Parquet, 80 parts (used by Dask and Polars)
python -m src.to_parquet --input ~/data/yelp/yelp_academic_dataset_review.json \
  --output-dir ~/data/yelp/parquet_64 --chunk-mb 64 --results /tmp/conversion_full.csv
```

The sample commands print `10000 rows, 8 parts`. The full conversion prints `6990280 rows`.
Use a new or empty Parquet output directory for each conversion. If you choose a new path for
an experiment, pass it as `INPUT_PARQUET` to the job launcher.

On the cluster, a Slurm CPU is a hardware thread, so a job with `W` workers requests `2 x W`
CPUs. The shared job runs on the `cpu` partition, node `fortran`, with a three-hour limit.

## Cluster workflow: baseline and strong scaling

Run commands from the repository folder on the cluster, in a fresh terminal (the settings
below are environment variables and stay set until you change them; if you used the sample
before, run `unset DATASET REFERENCE_TABLE`). First create the sequential correctness
reference:

```bash
bash jobs/baseline_sequential.sh
```

Wait for completion (`squeue -u $USER` shows the queue). The Slurm log is
`slurm-bench-<jobid>_1.out`, in the folder where the job was submitted; its first line gives
the path of the CSV (`grep -h output= slurm-bench-*.out`). Use that actual CSV:

```bash
export REFERENCE_TABLE="/actual/path/from/the/log/sequential_w1_rep1.csv"
REPS=1-5 bash jobs/baseline_sequential.sh
WORKER_LIST="1 2 4 8 16 32" bash jobs/submit_all.sh
```

These commands submit five sequential measurements with one worker and five measurements
for the process pool, Dask and Polars threads at 1, 2, 4, 8, 16 and 32 workers. Run the separate
Polars processes campaign below for that implementation. One run can create the correctness
reference. Use five runs for the timing baseline. Submission does not
guarantee that all jobs finish successfully: inspect their logs.

The queue accepts at most 8 jobs per user, and every repetition of an array counts (so does an
interactive Jupyter session). `jobs/submit_all.sh` therefore submits one array at a time and
waits for room in the queue; keep its terminal open, or start it in the background with
`nohup bash jobs/submit_all.sh > submit.log 2>&1 &`. With `WAIT=0` it stops at the first array
that does not fit and tells you where to continue. The complete set takes many hours: jobs run
one at a time.

For a sample experiment, set `export DATASET=sample` before creating its reference and before
submission. Never use a sample reference to validate full data. To submit only one method or
a smaller worker range:

```bash
OUT=results/final/polars VERSIONS=polars WORKER_LIST="1 2 4" bash jobs/submit_all.sh
```

Polars has two separate runners. `scripts/run_polars.py` is the original threaded
version, kept in both scaling comparisons. Its existing results and report remain in
`results/final/polars/` and `docs/polars_results_report.ipynb`.
`scripts/run_polars_processes.py` is the new version: workers receive distinct
Parquet batches, and each spawned process uses one computational thread.

For the full process experiment, `sbatch jobs/polars_campaign.sbatch` runs five
sequential repetitions and five repetitions at each of 1, 2, 4, 8, 16 and 32
processes in one allocation. It writes to `results/final/polars_processes/`.
Profiles use the separate 100k sample; see [profiling instructions](docs/profiling.md).
The campaign's default time limit is 24 hours; an `sbatch --time=...` option
can override it within the cluster's limits.

After the jobs finish, build the comparison table and runtime/speedup plots:

```bash
python scripts/analysis/strong_scaling_all.py
# The combined table and plot include Polars threads and Polars processes separately.
# For one approach and its saved sequential baseline:
python scripts/analysis/strong_scaling_comparison.py --dir results/final/polars
# For a sample experiment (its results are in results/final/sample); with fewer than five
# repetitions add --min-runs 1:
python scripts/analysis/strong_scaling_comparison.py --dir results/final/sample --min-runs 1
```

The analysis takes the latest submission of every configuration, so runs you submit now are
mixed with the ones saved in the repository, and a new sequential baseline changes every
speedup. With fewer than five repetitions, `strong_scaling_all.py` prints
`WARNING, fewer than 5 runs`, and `strong_scaling_comparison.py` marks the row
`incomplete repetitions` unless `--min-runs 1` is given; this is expected in a test. Do not
commit the results of a test run.

Strong scaling keeps the reviews fixed and increases workers. The analysis reads saved
results; it never reruns scoring. It selects the latest submission per configuration and
reports median, minimum, maximum and repetition count. Missing repetitions are flagged, not
filled from older submissions. In these scripts, speedup is the sequential median divided by
the parallel median: they give the figures "against the sequential reference" of the
[main results](#main-results) (for example, processes 20.45 and Dask 20.28 at 32 workers). The
notebook ([notebook](#analysis-notebook), sections 3 and 3.1) computes both speedups, S_seq and
S_own, and the one-worker overhead. Jobs with no saved timing CSV cannot be detected by
the analysis; check failed-job logs. Use `--runs` with specific file patterns to select
historical jobs. See [comparison details](docs/comparison.md).

## Weak scaling

Weak scaling increases reviews with workers (final experiment: 200,000 reviews per worker).
The saved experiment is in `results/final/weak/`. Its table and plot are rebuilt from the saved
timing rows, without running anything again, with:

```bash
python scripts/analysis/weak_scaling_comparison.py
```

To run the experiment again, write to a new folder (`results_test/weak_repro` below, which Git
ignores). `results/final/weak/submitted.csv` lists the 30 saved configurations, so with
`OUT_ROOT=results/final/weak` the launcher skips all of them, and new runs must not be mixed
with the saved ones.

Prepare the matching JSON/Parquet inputs once, then reuse them. The preparation runs
Python through Slurm to allocate resources; it does not benchmark the sentiment runners.

```bash
FULL=$HOME/data/yelp/yelp_academic_dataset_review.json DATA=$HOME/data/yelp/weak \
  OUT=results_test/weak_repro N_PER_WORKER=200000 sbatch jobs/make_weak_inputs.sbatch
```

The job writes `results_test/weak_repro/inputs.csv`. Its `sha256` column can be compared with
`results/final/weak/inputs.csv` to check that the samples are the saved ones.

After preparation, create the sequential reference of each input size: the same launcher
with only the sequential version, which runs one worker on each prepared sample. Use a
separate `OUT_ROOT`, so that these runs are not counted as the sequential repetitions of the
experiment. The jobs run one after another; the largest sizes take as long as the full-data
baseline. Wait for them (`squeue -u $USER`), then copy each table to
`sequential_n<reviews>.csv` in a reference directory:

```bash
DATA=$HOME/data/yelp/weak OUT_ROOT=$HOME/scratch/weak_refs N_PER_WORKER=200000 \
  VERSIONS=sequential REPS=1 bash jobs/submit_weak.sh

mkdir -p $HOME/scratch/weak_refs_tables
tail -n +2 $HOME/scratch/weak_refs/submitted.csv | while IFS=, read -r v w n reps job d; do
  cp $HOME/scratch/yelp_tables/job$job/sequential_w1_rep1.csv \
     $HOME/scratch/weak_refs_tables/sequential_n$n.csv
done
```

Check that every job log has `REFERENCE CREATED` (`grep -H "REFERENCE CREATED" slurm-bench-*.out`)
and that the folder has one file per size. Then submit the weak experiment and, after
completion, analyze it:

```bash
VERSIONS="sequential processes dask polars polars_processes" \
  DATA=$HOME/data/yelp/weak OUT_ROOT=results_test/weak_repro N_PER_WORKER=200000 \
  REFERENCE_DIR=$HOME/scratch/weak_refs_tables bash jobs/submit_weak.sh
python scripts/analysis/weak_scaling_comparison.py --dir results_test/weak_repro
```

`VERSIONS` names the five versions of the saved experiment; without it the launcher runs the
original four. The weak launcher submits what fits its queue limit; rerun it to submit remaining
configurations, or add `WAIT=1` to keep it waiting for room. The table and the plot of the
new runs go to `results_test/weak_repro/summaries/`. See
[weak-scaling inputs, queue settings and metrics](docs/weak_scaling.md), which also has a
test with 200 reviews per worker.

## Where the results are saved

Results are grouped by approach under `results/final/`:

```text
results/final/
  processes/   fixed-size process-pool measurements, sample profiles
  dask/        fixed-size Dask timings, logs, sample profiles and summaries
  polars/      fixed-size Polars measurements and its paired sequential baseline
  polars_processes/   fixed-size Polars processes measurements, paired sequential baseline, 100k profiles
  weak/        weak scaling for all approaches (inputs, submissions, n<reviews>/ folders)
  strong_scaling/   combined strong-scaling table, overheads and figure of all approaches
```

Inside an approach folder the layout is:

```text
<approach>/
  README.md
  timings/job<id>/<version>_w<workers>_rep<rep>.csv   one timing row per repetition
  slurm_logs/                                         job logs
  sample/timings/, sample/profiles/{python,syscalls}/ small-input runs and profiles
  summaries/                                          derived tables and figures
  old/, extra/                                        earlier campaigns and handover material
```

Weak runs use `results/final/weak/n<reviews>/`. Sentiment summary CSVs stay outside Git at
`~/scratch/yelp_tables/job<id>/` (override with `TABLE_ROOT`); their paths appear in the Slurm
log. Folders `old/` and `extra/` are excluded from the automatic strong-scaling analysis.
The [results index](results/final/README.md) lists the selected jobs of each campaign.

Yelp input data and the large validation tables stay outside Git.

## Analysis notebook

`notebooks/results_analysis.ipynb` reads the timing files above and rebuilds, without running
anything again, every table and figure used to compare the versions: strong scaling, Amdahl's
law, time per stage, idle time, Dask against processes, weak scaling, the task-size control
runs and the sequential baselines. Open it in Jupyter with the project's environment and
choose *Run all*. After new results are added to the repository, update the repository
(`git pull`) and run it again; it picks up the newest job of each configuration.

With the project's virtual environment active, install the notebook tools and register a
kernel in that environment. Run the whole notebook from the repository folder. The executed
copy is written to `/tmp`.

```bash
python -m pip install ipykernel nbconvert
python -m ipykernel install --sys-prefix --name yelp-sentiment
python -m nbconvert --to notebook --execute notebooks/results_analysis.ipynb \
  --ExecutePreprocessor.kernel_name=yelp-sentiment --ExecutePreprocessor.timeout=900 \
  --output-dir /tmp --output executed.ipynb
```

To open it in the Jupyter of the cluster instead, register the environment as a kernel with
`python -m ipykernel install --user --name yelp-sentiment` and choose that kernel.

## Correctness and validation

Every candidate runner calls `src/validation.py` after writing its summary. It matches
business/month groups to the sequential reference, checks counts and shares exactly, and
allows only tiny differences in mean sentiment. Validation failure prevents a timing row from
being recorded. Callers must select a reference for the same reviews; matching review counts
alone cannot prove input identity.

## Profiling

To profile a single method instead of collecting benchmark timings:

```bash
# Choose one mode:
VERSIONS=dask WORKER_LIST=4 REPS=1 EXTRA="--profile python" bash jobs/submit_all.sh
VERSIONS=dask WORKER_LIST=4 REPS=1 EXTRA="--profile syscalls" bash jobs/submit_all.sh
```

Python mode uses cProfile for separate stage files. Syscall mode uses strace to follow the
driver, workers and threads, assigning calls to marked stages and writing a CSV summary per
stage. Choose one mode per run. Syscall mode requires Linux/WSL and strace (`sudo apt install
strace` on Ubuntu); tracing must be allowed on the cluster. A bare `--profile` still selects
Python for older commands. Under Python 3.12 or newer the process-pool Python profile needs
`--start-method spawn`: cProfile became process-wide there, and a forked worker cannot start a
second profiler. Under the cluster's Python 3.11 the default `fork` works and is used.

Neither mode produces benchmark timing rows; both write and validate the sentiment table.
Syscall summaries show counts, errors and summed traced duration, not human elapsed time.
Warm-up, validation and other unmarked work are excluded. Tracing adds substantial overhead,
so start with the sample. `/usr/bin/time -v` separately records whole-process resource
statistics, including profiling overhead. Neither mode explains individual Rust operations.
See [profiling details](docs/profiling.md).

Timings use elapsed human time: startup is reported separately, and total elapsed is compute
+ table + write. Synthetic warm-up is outside timing and profiling; worker readiness is
prepared before compute. Overlapping parallel reading and scoring are not reported as
invented elapsed subdivisions. Polars still calls Python VADER once per review through
`map_elements`; reading and grouping improvements do not imply parallel VADER scoring.

### Consistent profiling campaign

The scaling benchmarks show how much faster each implementation becomes; the profiling campaign
supports the analysis of **why the gains become smaller as workers increase**. Earlier profiles
used different sample sizes and worker configurations. This campaign instead uses the same random
sample of **1,000,000 reviews** (seed 2026), supplied as matching JSON and Parquet inputs.

Each parallel method runs with **1, 2, 4, 8, 16 and 32 workers**; sequential runs with one.
Every configuration is profiled once with Python and once with syscalls, giving **50 profiled
runs**, plus a normal sequential run to create the sample's correctness reference. The wrapper
calls the existing shared job, runs configurations consecutively and validates every output.
It can run the complete campaign in one allocation; the saved campaign used consecutive jobs
**45151 and 45152**, with the same index used to resume the remaining configurations.

| Method | Profiling task setting |
|---|---|
| Processes | 4 MiB JSON pieces: 182 tasks, instead of the benchmark's 64 MiB pieces |
| Dask | 182 Parquet file tasks, prepared from 4 MiB JSON ranges; 4,096-row reading batches |
| Polars threads | Existing threaded pipeline; Python callbacks are recorded per thread |
| Polars processes | At most 1,024 reviews per task: 1,078 tasks |

These task counts describe the saved million-review sample. Smaller pieces ensure that the
process methods have enough tasks for 32 workers, but also change scheduling and load balance.
They are profiling-specific settings; normal benchmark defaults remain unchanged.

Prepare the inputs and activate the cluster environment using the
[campaign instructions](docs/profiling.md#profiling-campaign-every-method-on-one-1000000-review-sample),
then submit from the repository root:

```bash
sbatch jobs/profile_campaign.sbatch
```

The job requests 64 Slurm CPUs and 128 GiB, with two Slurm CPUs per worker in each run step.
Submitting again skips combinations already marked complete in the index. This campaign selects
its own million-review inputs; the ordinary `DATASET=profile` default remains 100k.

The [campaign index](results/final/profile_campaign/campaign_index.csv) records the settings,
validation, warnings and exact result paths. The [campaign summary](results/final/profile_campaign/summary.md)
compares the recorded worker activity. Profiles and logs stay in each method's existing results
folders, alongside earlier profiles in separate job directories. Parallel runs also save
`workers.csv` and, for task-based methods, `tasks.csv`, recording review counts, CPU time and
activity timestamps where available. Overlapping worker durations are not overall elapsed time.

**These results are diagnostics, not replacement benchmarks.** Profiling adds overhead, and the
sample's task settings differ from some full-data runs. Use the profiles to investigate repeated
work, uneven completion and coordination, while retaining the original strong- and weak-scaling
timings for performance comparisons. See the [campaign README](results/final/profile_campaign/README.md)
for the completed runs and their limitations.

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

10k reviews are a reasonable debugging size for four cores, but Python VADER and worker
startup still take time. Small inputs help find parsing, scoring, grouping and validation
errors; they may miss full-data memory or cluster-specific issues.

- `scripts/validation/preflight_dask.py`: optional dependency, input and small-run checks
  before a cluster experiment; not called by benchmark jobs.
- `scripts/analysis/bench_merge.py`: synthetic benchmark comparing copying a merged table
  with updating it in place. It checks matching results, without reading Yelp reviews or
  running VADER. It is not part of strong or weak scaling.
- `scripts/run_template.py`: structure for adding another comparable runner; see
  [how to add a version](docs/how_to_add_a_version.md).

## Documentation index

| Document | What it covers |
|---|---|
| [docs/comparison.md](docs/comparison.md) | How saved runs are selected and compared |
| [docs/processes_results_report.ipynb](docs/processes_results_report.ipynb) | Process-pool design, measurements, profiles and analysis |
| [docs/dask_results_report.ipynb](docs/dask_results_report.ipynb) | The validated Python 3.12 Dask campaign and analysis |
| [docs/polars_results_report.ipynb](docs/polars_results_report.ipynb) | Original Polars threads: measurements, profiles and analysis |
| [docs/polars_processes_results_report.ipynb](docs/polars_processes_results_report.ipynb) | Polars processes: measurements, profiles and analysis |
| [docs/sequential_results_report.ipynb](docs/sequential_results_report.ipynb) | Historical sequential baseline and workload characterization |
| [docs/weak_scaling.md](docs/weak_scaling.md) | Weak-scaling inputs, queue settings and metrics |
| [docs/profiling.md](docs/profiling.md) | The two profiling modes |
| [docs/how_to_add_a_version.md](docs/how_to_add_a_version.md) | Adding a new version to the comparison |
| [docs/license.md](docs/license.md) | Dataset licence review |
| [results/final/README.md](results/final/README.md) | Index of the saved campaigns |

## Data and licence

The reviews come from the Yelp Open Dataset, which is used here for an academic course
project under its Dataset User Agreement. The data and the files derived from it (samples,
Parquet, per-review scores) are not part of this repository and must not be published: only
aggregated tables and figures are. See [docs/license.md](docs/license.md) for the rules that
the project follows.

## Use of generative AI

We used Claude (Anthropic) and Codex (OpenAI ChatGPT) during this project. They helped us in
the following ways:

- **Code and debugging.** We used them to write and improve parts of the code (for example the
  shared run scripts, the analysis scripts and the Slurm job scripts), and to understand the
  error messages that our code and the cluster returned (for example, missing packages, Python
  version problems and validation failures) and how to fix them.
- **Understanding concepts and tools.** We asked them to explain the concepts of the course and
  of the tools we used: the Global Interpreter Lock, processes and threads, Dask, Polars,
  Parquet and partitions, strong and weak scaling, speedup, efficiency, Amdahl's law and
  profiling. We had seen some of these topics in class, but while working on the project we
  had conceptual doubts, and also technical doubts about how to compute these quantities in
  code (for example, how to calculate speedup, efficiency, serial fraction or medians from the
  timing files). We used the explanations to solve those doubts and to prepare for the
  questions about the project.
- **Checking deliverables.** We used them to read the assignment and the professor's feedback,
  to list every deliverable and requirement, and to check the repository against that list
  (README instructions, tests, results files, notebook and report content).
- **Report.** We used them to correct the grammar of the report and to organise its structure.
- **Presentation.** We used them to generate the videos, animations and visualisations that
  appear in the presentation, and to check that the figures on the slides matched the saved
  results.
