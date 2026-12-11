# Weak scaling (Members A and B)

Strong scaling keeps the problem fixed and adds workers. Weak scaling gives every worker the same
amount of work: with p workers the problem has p x N reviews, N = 200,000 reviews per worker.
If nothing gets in the way, the time stays the same (Lecture 16).

    efficiency  E(p) = T(1, N) / T(p, p x N)        1.0 = the time does not grow

| Workers p | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|---|
| Reviews (p x N) | 200,000 | 400,000 | 800,000 | 1,600,000 | 3,200,000 | 6,400,000 |
| One worker alone, measured (s) | 60.0 | 119.7 | 241.4 | 483.3 | 961.9 | 1,925.0 |

The last row is the sequential version measured on each sample (median of 5 runs on fortran,
`results/final/weak/summaries/weak_scaling_table.csv`): about 0.30 ms per review at every size
(linearity 0.998-1.007).

Why N = 200,000. The problem with 32 workers must fit in the real file without repeating reviews:
32 x N <= 6,990,280, so N <= 218,446. The smallest input, 200,000 reviews, must still represent the
full file: with the sample-size formula of `docs/profiling.md`, n = (1.96 x CV / E)^2 with CV = 1.36, a
random sample of 200,000 reviews gives the mean cost per review within about 0.6 % at 95 % confidence.
The measurements agree: the bytes per review are 763.4-764.3 at the six sizes, and the sequential
version costs the same per review at every size. With this N a run with 1 worker takes about 60 s,
against a startup of at most 0.2 s.

## 1. Inputs

`jobs/make_weak_inputs.sbatch` runs `src/make_weak_inputs.py`, which uses B's `make_sample.py` and
`to_parquet.py`. For every p it writes, outside Git (Yelp licence, `docs/license.md`):

- `weak_<reviews>.json`: a random sample of p x N reviews of the full file, seed 42, in the order of the file.
  Random and not "the first lines": VADER's cost depends on the length of a review, so every size must have
  the same mix of reviews. The manifest shows it: the bytes per review are the same at every size.
- `weak_<reviews>_parquet/`: the same reviews for Dask and Polars, `PARTS_PER_WORKER` parts per worker
  (default 4), so there are always more parts than workers. E gives the best value.

The job checks that the JSON and the Parquet (read back from disk) have exactly p x N reviews, and writes
`inputs.csv` (size, seed, bytes per review, parts, fingerprint of every sample) and `conversion.csv`.

    DATA=$HOME/scratch/weak_test sbatch jobs/make_weak_inputs.sbatch   # test: 200 reviews per worker, from sample_10k.json
    FULL=$HOME/data/yelp/yelp_academic_dataset_review.json DATA=$HOME/data/yelp/weak \
        OUT=results/final/weak N_PER_WORKER=200000 sbatch jobs/make_weak_inputs.sbatch

The real inputs take about 10 GB of JSON plus the Parquet folders. Check the quota first.

## 2. Runs

`jobs/submit_weak.sh` submits every version through the shared job (`jobs/submit_all.sh`, `jobs/run.sbatch`):
the same 2 x workers CPUs, memory rule, node and repetitions as the strong-scaling runs. The parallel
versions run with p workers on the sample of p x N reviews. The sequential version runs with 1 worker on
every sample: that is what one worker needs for each problem size (the `linearity` and `scaled_speedup`
columns). The efficiency of a version uses its own runs with 1 worker as T(1, N) (section 3).

Every parallel run is validated against the sequential table of the same sample, so the references come
first (see "Sequential references for automatic validation" below). A test with 200 reviews per worker,
after making the test inputs of section 1:

    # 1. References: the sequential version once on every test sample, in its own folder.
    DATA=$HOME/scratch/weak_test OUT_ROOT=$HOME/scratch/weak_test_refs VERSIONS=sequential REPS=1 bash jobs/submit_weak.sh
    # Wait for the jobs (squeue -u $USER), then copy every table to the reference folder.
    mkdir -p $HOME/scratch/weak_test_refs_tables
    tail -n +2 $HOME/scratch/weak_test_refs/submitted.csv | while IFS=, read -r v w n reps job d; do
      cp $HOME/scratch/yelp_tables/job$job/sequential_w1_rep1.csv $HOME/scratch/weak_test_refs_tables/sequential_n$n.csv
    done
    # 2. The plan: prints it, checks the inputs and the references, submits nothing.
    DRY_RUN=1 DATA=$HOME/scratch/weak_test REFERENCE_DIR=$HOME/scratch/weak_test_refs_tables bash jobs/submit_weak.sh
    # 3. A small test.
    DATA=$HOME/scratch/weak_test REFERENCE_DIR=$HOME/scratch/weak_test_refs_tables VERSIONS=template WORKER_LIST="1 2" REPS=1 bash jobs/submit_weak.sh

The real runs (README, "Weak scaling") use `DATA=$HOME/data/yelp/weak`, `N_PER_WORKER=200000` and their own
`REFERENCE_DIR`. The saved experiment is in `results/final/weak`: its `submitted.csv` lists the 30
configurations, so the launcher skips them there. To run the experiment again, give another `OUT_ROOT`
(the README uses `results_test/weak_repro`) and read it with `--dir`.

- Best configuration of a version, from its owner: `EXTRA_processes="--batch-size ..."`, `EXTRA_dask=...`,
  `EXTRA_polars=...`. It is passed to the script and ends up in the `config` column.
- Queue: one user may have 8 jobs in the queue and every repetition is a job. The script submits what fits,
  writes it in `submitted.csv` and stops; run the same command again later and it goes on. `WAIT=1` keeps it
  waiting instead. If Slurm accepts more than 8, raise `MAX_QUEUED`.
- A configuration that failed: delete its line in `submitted.csv` (or use `FORCE=1`) and run the command again.
- Before repeating a version (for example after a change in the merge), move its old rows out of
  `results/final/weak/`: duplicate repetition numbers are rejected; select the desired experiment with `--runs`.
- Time: the plan before the runs was about 1.4 hours per repetition for the sequential version. Measured:
  1.05 hours (the sum of the six times above, 3,791 s). A version that does not scale costs the same. A
  version that scales needs about 8 minutes per repetition (processes: 495 s).
- `--dependency=singleton` makes one configuration wait for the previous one. The five repetitions of a
  configuration are one array, and Slurm starts as many of them as the user limits allow (4 running jobs and
  64 CPUs per user, project brief, section 4). In the saved runs three or four repetitions ran at the same
  time at 1, 2, 4 and 8 workers, one or two at 16 workers and one at 32 workers (see "The saved runs" below).

## 3. Table and plot

    .venv/bin/python scripts/analysis/weak_scaling_comparison.py                               # elapsed_s = compute + table + write
    .venv/bin/python scripts/analysis/weak_scaling_comparison.py --metric compute_s            # only the compute stage
    .venv/bin/python scripts/analysis/weak_scaling_comparison.py --dir results_test/weak --n-per-worker 200    # the test runs

| Column | Meaning |
|---|---|
| `median_s`, `min_s`, `max_s`, `runs` | time of the configuration: median and spread of its repetitions |
| `baseline`, `t1_s` | T(1, N): the same version with 1 worker; if it has no such runs, the sequential version |
| `efficiency`, `_lo`, `_hi` | T(1, N) / T(p, p x N) with the median, the slowest and the fastest run |
| `efficiency_vs_sequential` | the same against the sequential T(1, N): it also counts the fixed cost of the version |
| `scaled_speedup` | sequential time on p x N reviews / T(p, p x N): times faster than 1 worker on the same problem |
| `linearity` | sequential rows: T(1, p x N) / (p x T(1, N)). 1.0 = the same cost per review at every size |
| `merge_s`, `table_s`, `write_s` | serial stages; they grow with the problem, so they pull the efficiency down |
| `idle_share` | idle_s / (workers x compute_s): share of the worker time that was not used. Filled only where idle_s was measured: in the saved table, the processes rows (the Dask weak runs are older than the idle measurement, and the Polars threads version does not measure it) |
| `score_us_per_review` | score_s / reviews, for the versions that time the scoring as one stage: sequential and Polars. Processes and Dask score inside overlapping worker tasks, so score_s is not recorded for them |
| `load_max`, `nodes` | highest node load and the nodes of the runs, to explain outliers |

The script prints a NOTE for every configuration with fewer than 5 runs, for a version whose baseline is
the sequential one, and when the runs come from more than one node. Nothing is removed.

## 4. What to expect and how to read it

- `linearity` close to 1.0 confirms the design: the samples cost the same per review (measured: 0.998-1.007).
- `table_s + write_s` is serial and grows with the number of (business, month) rows. Estimate before the
  runs: 20.5 s in the first full sequential baseline (9.13 + 11.34) and T(1, N) of about 80 s, so a version
  whose compute stage scaled perfectly would still need about 80 + 19 s at p = 32: E(32) of about 0.8 on
  `elapsed_s`. Measured: 14.1 s (7.27 + 6.82) on 6,400,000 reviews and T(1, N) of 59-63 s, which gives about
  the same limit, 0.82. The measured efficiencies at p = 32 are lower, 0.64 (processes) and 0.65 (Dask): the
  rest of the loss is in the compute stage. Compare with `--metric compute_s`.
- Why weak scaling is not flat (Lecture 16): costs that come once per worker (creating it, sending data,
  collecting and merging its results), anything the workers share (memory, caches, cores), and the second
  hardware thread of a core. `merge_s` and, where they are filled, `idle_share` and `score_us_per_review`
  separate these.
- The label `cache=warm` is what the launcher writes; nothing forces the page cache. The first read of
  100,000 reviews took 6.0 s, later reads 0.35-0.46 s
  ([historical profiling analysis](sequential_results_report.ipynb)); on 200,000 reviews that is about 12 s of a 60 s run. Look at `read_s` when the
  first repetition of a configuration is the slow one.

## Sequential references for automatic validation

Before candidate runs, set `REFERENCE_DIR` to an external folder containing
`sequential_n<reviews>.csv` for each problem size (for example
`sequential_n200000.csv`). These must be the actual sequential one-worker
summaries of the matching seeded JSON samples. They can be saved there with
`--output` or copied from the sequential job outputs. Run sequential baselines
first with `VERSIONS=sequential` if the references do not yet exist.
`submit_weak.sh` supplies the matching file as `REFERENCE_TABLE` to the shared
job. Every candidate validates its saved output before logging a timing row.
Tables from new shared-job submissions live in unique job-ID folders under
`~/scratch/yelp_tables/`; the timing CSV layout is unchanged.

New job measurements are saved under `n<reviews>/timings/job<id>/`; profiling runs use `n<reviews>/profiles/<python|syscalls>/job<id>/`. The comparison writes its table and plot under `summaries/`. Older `n<reviews>/runs.csv` files remain readable; select either old or new runs with `--runs` if both contain the same repetitions.

The default comparison reads the active `n<reviews>/` folders.
The batch-size control experiments below provide additional measurements.
See [the weak results index](../results/final/weak/README.md).

## The saved runs

The table and the plot in `results/final/weak/summaries/` are rebuilt from the saved timing rows by the
first command of section 3. The rows were measured on five days (the `date` column of every row):

| Rows | Jobs | Measured on |
|---|---|---|
| Sequential, six sizes | 41065-41093 | 1 Dec, 09:04-11:10 |
| Dask and Polars, 16 and 32 workers | 41494, 41503, 41561, 41572 | 2 Dec |
| Dask and Polars, 1 to 8 workers | 42100-42157 | 4 Dec, 03:05-04:01 |
| Processes, six sizes | 43241-43278 | 6 Dec, 14:52-15:48 (repeated to measure the idle time) |
| Polars processes, six sizes | 44562-44588 | 10 Dec, 23:18-23:52 (after its prediction, see below) |

The versions were therefore not measured at the same time. The efficiency of a version divides two of its
own times, so it does not depend on the other versions. Differences of a few percent between versions are
within the run-to-run variation of the shared node: the three full-data sequential baselines differ by up
to 5 % (2,191.5 s with a node load of 50-79 and 2,104.4 s, both on 5 Dec, and 2,095.5 s on 10 Dec).

Repetitions of one configuration ran at the same time when the user limits allowed it (section 2). The
finish times show it: processes with 1 worker (job 43241) ended repetitions 1-3 at 14:52:27-29 and
repetitions 4-5 at 14:53:31, each lasting about 61 s.

Two configurations have outliers. They are kept in the table:

- Polars, 32 workers (2 Dec): `write_s` was 10.1, 134.4, 30.7, 39.0 and 12.2 s in the five repetitions,
  against about 6.8 s for the other versions on the same 6.4 million reviews. The node load at the end of
  these runs was 24-62; the cause was not investigated. The efficiency is 0.030 with or without that stage
  (0.0298 on `elapsed_s`, 0.0304 with `--metric compute_s`).
- Dask, 32 workers (2 Dec): two of the five repetitions are slow, for different reasons. In the first, the
  compute stage took 113.1 s against 73-81 s in the other four: it is the maximum of the configuration,
  127.4 s, and the lower end of its efficiency bar, 0.49. In the fourth, writing the table took 33.7 s
  against 6.8-10.2 s (114.6 s in total). The median, 96.3 s, is a repetition with neither problem.

## Batch-size control runs (p = 32)

Two extra campaigns locate where the idle time of the processes version comes
from at 32 workers (the `idle_share` column of the comparison). With the
default 64 MiB the 6.4M-review input is cut into 73 batches (2.3 per worker;
the last round has 9):

- `results/weak_batch96/`: `--batch-size 51000000` cuts the 6.4M-review input
  into exactly 96 batches, 3 full rounds of 32 with no empty slots in the last
  round. The idle share stays at 0.192 against 0.189 with the default 64 MiB,
  so the idle does not come from empty last-round slots.
- `results/weak_batch16/`: `--batch-size 16777216` (16 MiB, 292 batches, about
  9 per worker). The idle share falls to 0.065 and the median from 96.0 s to
  82.8 s: the idle is load imbalance between workers, and smaller batches let
  the pool even it out, at the cost of more merges (merge_s 3.4 s to 5.3 s).

Both used VERSIONS=processes WORKER_LIST=32, 5 repetitions, and the same
inputs, node and references as the main campaign. Compare them with
`--dir results/weak_batch96` or `--dir results/weak_batch16`. These folders
have no 1-worker runs, so their tables have no efficiency. The analysis
notebook divides the 1-worker time of the main campaign (61.07 s) by their
medians: 0.65 with 96 batches and 0.74 with 16 MiB, against 0.64.

To run a control again, give a new `OUT_ROOT` (the saved folders list their
configuration in `submitted.csv`, so the launcher skips it there):

    EXTRA_processes="--batch-size 51000000" VERSIONS=processes WORKER_LIST=32 \
      DATA=$HOME/data/yelp/weak OUT_ROOT=results_test/weak_batch96 N_PER_WORKER=200000 \
      REFERENCE_DIR=$HOME/scratch/weak_refs_tables bash jobs/submit_weak.sh
    .venv/bin/python scripts/analysis/weak_scaling_comparison.py --dir results_test/weak_batch96

Use `--batch-size 16777216` and another folder for the 16 MiB control.

## Polars processes: prediction before the runs

Written on 10 Dec 2026, before the weak-scaling jobs of this version were submitted. The process-based
Polars version (`scripts/run_polars_processes.py`) has a strong-scaling campaign (job 44220) and no
weak-scaling runs yet. Its series uses the launcher of section 2 with `VERSIONS=polars_processes`: the
same inputs, references, CPUs per worker and repetitions as the other versions, and no change in code.

Hypothesis: of the three causes that make the time of the process pool grow with p, this version keeps
two and loses one.

- Serial stages, kept: `table_s + write_s` is the same code in one process, 0.64 s on 200,000 reviews
  and 14.09 s on 6,400,000 (sequential rows of the saved table).
- Slower workers, kept: in job 44220 a review cost 295 microseconds of worker time with 1 process and
  364 with 32 (worker time per review = (workers x compute_s - idle_s) / reviews).
- Idle workers, lost: its tasks have at most 1,024 reviews, nearly 200 per worker at every size, so a
  worker with slow tasks does fewer of them. Job 44220 measured an idle share of 0.15 % with 1 process
  and 1.0 % with 32; the process pool has 17 % with 2 workers and 18.9 % with 32 in the saved weak table.

Model: T(p) = 200,000 x c(p) / (1 - idle_share(p)) + table_s + write_s, with c(p) the worker time per
review.

| p | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---:|---:|---:|---:|---:|---:|
| `table_s + write_s`, measured (s) | 0.64 | 1.31 | 2.60 | 4.83 | 8.53 | 14.09 |
| T with c(p) growing as in the pool's strong scaling (s) | 59.8 | 60.6 | 62.5 | 65.4 | 72.6 | 82.3 |
| T with c(p) of its own strong scaling (s) | 59.8 | 61.4 | 63.1 | 76.3 | 80.4 | 87.7 |
| Predicted efficiency | 1.00 | 0.97-0.99 | 0.95-0.96 | 0.78-0.91 | 0.74-0.82 | 0.68-0.73 |
| Limit set by the serial stages | 1.00 | 0.99 | 0.97 | 0.93 | 0.88 | 0.82 |
| Process pool, measured | 1.00 | 0.83 | 0.74 | 0.72 | 0.63 | 0.64 |

c(p) of its own strong scaling (job 44220): 295.1, 300.1, 302.0, 356.4, 357.5 and 364.4 microseconds
with 1 to 32 processes. In the pool's strong scaling (jobs 43156 to 43230) it is 298.8, 299.4, 302.9,
306.0, 322.9 and 341.9; the first predicted row applies that growth to 295.1. The idle share is the one
of job 44220 in both rows.

The prediction is wrong if the idle share passes about 5 % at any p, if the efficiency with 32 workers
is at or below the 0.64 of the process pool, or if the efficiency with 2 workers is below about 0.95.

The range is wide with 8 and 16 workers because the saved runs disagree on c(p) there. In job 44220 it
jumps from 302 to 356 microseconds between 4 and 8 processes, in all five repetitions; that campaign ran
every configuration inside one allocation of 64 CPUs, and this launcher submits one job per
configuration. In the saved weak runs of the process pool a review cost about 300 microseconds in two
repetitions with 4 workers and 363 to 376 in the other three, and 328 to 384 with 8 and 16 workers.
Both predicted rows assume about 300 microseconds with 4 workers; the slow group would give 75 s
(efficiency 0.79). The series shows which cost a review has when every configuration is its own job.

## Polars processes: result

Measured on 10 Dec 2026 (jobs 44562 to 44588), after the prediction above was committed (23:17:42; the
first runs started at about 23:18). The 30 runs passed the validation. Medians of 5 runs, from
`weak_scaling_table.csv`:

| p | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---:|---:|---:|---:|---:|---:|
| Predicted T (s) | 59.8 | 60.6-61.4 | 62.5-63.1 | 65.4-76.3 | 72.6-80.4 | 82.3-87.7 |
| Measured T, median (s) | 60.3 | 61.0 | 69.0 | 72.0 | 79.4 | 86.3 |
| Fastest and slowest run (s) | 59.4-65.0 | 60.3-61.2 | 62.9-76.9 | 66.5-77.1 | 77.4-81.5 | 85.5-91.0 |
| Predicted efficiency | 1.00 | 0.97-0.99 | 0.95-0.96 | 0.78-0.91 | 0.74-0.82 | 0.68-0.73 |
| Measured efficiency | 1.00 | 0.99 | 0.87 | 0.84 | 0.76 | 0.70 |
| `idle_share` | 0.002 | 0.002 | 0.005 | 0.014 | 0.007 | 0.011 |
| `idle_share` of the process pool | 0.006 | 0.172 | 0.112 | 0.128 | 0.171 | 0.189 |

The three results that would have refuted the hypothesis did not occur: the idle share is at most 1.4 %
(limit 5 %), the efficiency with 32 workers is 0.70 (process pool 0.64, Dask 0.65) and the efficiency
with 2 workers is 0.99. With 32 workers the run takes 86.3 s, against 96.0 s for the process pool and
96.3 s for Dask. The measured times are inside the predicted ranges with 2, 8, 16 and 32 workers; with
1 worker the time is 0.9 % above the predicted 59.8 s.

The prediction missed with 4 workers: 69.0 s and 0.87, not 62.5-63.1 s and 0.95-0.96.
The five runs go from 62.9 s to 76.9 s. The worker time per review, (workers x compute_s - idle_s) /
reviews, explains it:

| p | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---:|---:|---:|---:|---:|---:|
| Worker time per review, median (microseconds) | 298 | 298 | 331 | 331 | 349 | 358 |
| Lowest and highest of the 5 runs | 293-321 | 294-298 | 300-371 | 306-360 | 343-362 | 353-360 |
| CPU time per review from `time -v`, median | 307 | 310 | 341 | 343 | 360 | 366 |

The cost of a review does not jump at 8 processes as in job 44220. It is already higher with 4 workers,
and with 4 and 8 workers it changes from one repetition to the next, between about 300 and 370
microseconds, with the same code, input and settings. With 16 and 32 workers every run is between 343 and
362. The CPU time per review rises with it, so the workers are executing more slowly and not waiting.
The cause was not identified.

Where the 26.0 s added between 1 and 32 workers go (medians): `table_s + write_s` from 0.64 s to 14.17 s,
+13.5 s (52 %); busy time per worker from 59.6 s to 71.4 s, +11.8 s (45 %); idle time per worker from
0.1 s to 0.8 s, +0.7 s (3 %). For the process pool the same split is 38 %, 18 % and 43 %.

One run has more idle time than the rest: the first with 32 workers, 6.5 % (160.8 worker-seconds, 91.0 s
in total), against 0.9-1.2 % in the other four. The first runs on the 8- and 16-worker inputs show the
same at a smaller size (1.3-1.5 % against 0.4-0.6 %, and 2.7 % against 0.7 %). The runner reads the
metadata of every Parquet part before it submits the first task, and that time counts as idle; a first
read of files not used for several days would explain it, but it was not measured.
