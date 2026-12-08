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
every sample: that is T(1, N) and also what one worker needs for the bigger problems.

    DRY_RUN=1 DATA=$HOME/scratch/weak_test bash jobs/submit_weak.sh        # prints the plan, checks the inputs
    DATA=$HOME/scratch/weak_test VERSIONS=template WORKER_LIST="1 2" REPS=1 bash jobs/submit_weak.sh    # test
    DATA=$HOME/data/yelp/weak OUT_ROOT=results/final/weak N_PER_WORKER=200000 bash jobs/submit_weak.sh

- Best configuration of a version, from its owner: `EXTRA_processes="--batch-size ..."`, `EXTRA_dask=...`,
  `EXTRA_polars=...`. It is passed to the script and ends up in the `config` column.
- Queue: one user may have 8 jobs in the queue and every repetition is a job. The script submits what fits,
  writes it in `submitted.csv` and stops; run the same command again later and it goes on. `WAIT=1` keeps it
  waiting instead. If Slurm accepts more than 8, raise `MAX_QUEUED`.
- A configuration that failed: delete its line in `submitted.csv` (or use `FORCE=1`) and run the command again.
- Before repeating a version (for example after a change in the merge), move its old rows out of
  `results/final/weak/`: duplicate repetition numbers are rejected; select the desired experiment with `--runs`.
- Time: about 1.4 hours per repetition for the sequential version (the sum of the estimates above), so about
  7 hours for 5 repetitions. A version that does not scale costs the same. A version that scales needs
  about 10 minutes per repetition. Jobs run one at a time (`--dependency=singleton`), so plan about 16 hours
  of fortran for all four versions, and submit early.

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
| `idle_share` | idle_s / (workers x compute_s): share of the worker time that was not used |
| `score_us_per_review` | score_s / reviews, added over the workers: if it grows with p, workers slow each other down |
| `load_max`, `nodes` | highest node load and the nodes of the runs, to explain outliers |

The script prints a NOTE for every configuration with fewer than 5 runs, for a version whose baseline is
the sequential one, and when the runs come from more than one node. Nothing is removed.

## 4. What to expect and how to read it

- `linearity` close to 1.0 confirms the design: the samples cost the same per review.
- `table_s + write_s` is serial and grows with the number of (business, month) rows. In the full sequential
  run it is 20.5 s (9.13 + 11.34). With T(1, N) of about 80 s, a version whose compute stage scaled perfectly
  would still need about 80 + 19 s at p = 32: E(32) of about 0.8 on `elapsed_s`. Compare with `--metric compute_s`.
- Why weak scaling is not flat (Lecture 16): costs that come once per worker (creating it, sending data,
  collecting and merging its results), anything the workers share (memory, caches, cores), and the second
  hardware thread of a core. `idle_share`, `merge_s` and `score_us_per_review` separate these.
- The label `cache=warm` must be true. The first read of 100,000 reviews took 6.0 s, later reads 0.35-0.46 s
  (`docs/profiling_sample.md`); on 200,000 reviews that is about 12 s of an 80 s run. Look at `read_s` when the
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

The earlier `weak_contended/` and `weak_contended_2/` campaigns are preserved at
`results/final/weak/old/contended/` and `results/final/weak/old/contended_2/`.
The default comparison reads the direct `n<reviews>/` folders and excludes these
archives. Supporting material outside the shared layout belongs in `extra/`.
See [the weak results index](../results/final/weak/README.md).

## Batch-size control runs (p = 32)

Two extra campaigns locate where the idle time of the processes version comes
from at 32 workers (the `idle_share` column of the comparison):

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
`--dir results/weak_batch96` or `--dir results/weak_batch16`.
