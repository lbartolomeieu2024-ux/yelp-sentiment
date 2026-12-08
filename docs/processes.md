# Process pool (Member D)

## Purpose

This version answers the same question as the sequential baseline: how does review sentiment
change for each business and month? It uses the same VADER scorer and the same counters. The only
difference is that several processes work at the same time, each on its own part of the file.

Think of a 5 GB book that has to be read and scored. One reader needs 36 minutes. With 32 readers,
each one takes some chapters, scores them and hands back a small tally sheet. At the end one person
adds up the sheets.

Why processes and not threads: VADER is pure Python. In one process only one thread can run Python
code at a time (the GIL, Lecture 15), so threads would take turns. Every process has its own
interpreter and its own GIL, so 32 processes really work at the same time.

## Files and processing steps

- `scripts/run_processes.py`: the process-pool version. Only section 4 (the engine) is ours; the
  rest is the shared template.
- `src/io_utils.py`: cuts the file into byte ranges and reads one range.
- `src/aggregate.py`: `process_batch` (score and count) and `merge_into` (add two tables).

The pipeline has four steps:

1. **Cut.** The main process cuts the JSON file into pieces of 64 MiB that end at a line break.
   The full file gives 80 pieces.
2. **Read and score.** Each worker gets only `(path, start, end)`: where its piece starts and ends.
   It opens the file itself, reads its piece and scores every review. Sending the review text to
   the workers would mean copying 5 GB between processes, so we send three small values instead.
3. **Merge.** The worker returns a small table of counters per (business, month). The main process
   adds these tables together in the order of the file, while the workers keep scoring. Same order
   every run, so the output is always the same.
4. **Table and write.** The main process builds the final table and writes the CSV. Only one
   process does this.

## Design choices

| Choice | Why | Evidence |
|---|---|---|
| Pieces of 64 MiB (80 pieces) | One piece is about 26 s of scoring, so the cost of sending a task and getting a result back is tiny next to the work. The table a worker returns stays small. | Merging all 80 tables takes about 5 s in total. |
| Send only `(path, start, end)` | Arguments are copied to the worker (Lecture 15). Three values cost nothing; the review text is 5 GB. | Starting the pool takes 0.07 s. |
| Merge while the workers score, in file order | The main process is free while it waits, so the merge hides behind the scoring. File order gives the same table every run. | Pilot with 8 workers: merge at the end 730 s (one run), merge as results arrive 634 s (`results/old_merge_at_end/`, `results/pilot/`). |
| `merge_into` (Irene's in-place merge) | Its cost grows with the small table that arrives, not with the big total. | `scripts/analysis/bench_merge.py` |
| Start method `fork` | A worker starts as a copy of the main process, with VADER already loaded. It is the fastest start on Linux. | `spawn` is used only for profiling (see Limitations). |
| One thread per process | All the parallelism has to come from the workers. Extra library threads would fight for the same cores (Lecture 17). | `set_threads(1)` before the imports. |
| 2 Slurm CPUs per worker | A Slurm CPU is a hardware thread; two of them are one physical core. Same rule for every version. | `jobs/submit_all.sh` |

64 MiB is not the best size for 32 workers: Irene's control runs show that 16 MiB gives less idle
time (see below). We kept 64 MiB so that every row of the results table uses the same setting.

## How to run it

Small test, from the repository folder with the environment active (`source .venv/bin/activate`).
It must print `VALIDATION PASS`:

```bash
python scripts/run_sequential.py --input /home/pc36/data/yelp/sample_10k.json --n-reviews 2000 \
    --output /tmp/seq.csv --results /tmp/r.csv
python scripts/run_processes.py --input /home/pc36/data/yelp/sample_10k.json --n-reviews 2000 \
    --workers 2 --output /tmp/proc.csv --results /tmp/r.csv --reference /tmp/seq.csv
```

Full file on the cluster, through the shared job:

```bash
export INPUT_JSON=/home/pc36/data/yelp/yelp_academic_dataset_review.json
export OUT=results/final/processes

# 1. Sequential baseline, 5 repetitions. The table of repetition 1 is the reference.
DATASET=full REPS="1-5%1" EXTRA="" bash jobs/baseline_sequential.sh
export REFERENCE_TABLE=$HOME/scratch/yelp_tables/job<id>/sequential_w1_rep1.csv

# 2. The pool, one worker count at a time: 1, 2, 4, 8, 16, 32.
DATASET=full VERSIONS=processes WORKER_LIST=1 REPS="1-5%1" EXTRA="" bash jobs/submit_all.sh

# 3. Table and plot.
python scripts/analysis/strong_scaling_comparison.py --dir results/final/processes
```

- Options of this version: `--batch-size` (bytes per piece, default 67108864) and `--start-method`.
  Through the job: `EXTRA="--batch-size 16777216"`.
- Queue: one user may have 8 jobs in the queue and every repetition is a job, so submit one worker
  count, wait, then the next. The limit of 64 CPUs per user means 32 workers at most.
- Time: about 37 min per repetition for the sequential version and 35 min for 1 worker; about 2 min
  for 32 workers. The whole set is about 9 hours of fortran.
- Submit when the node is quiet. Our first daytime runs (2 to 4 Dec, node load up to 480) differed
  by up to 25% between repetitions and were not used (`results/final/processes/old/daytime/`).
- Profile: `EXTRA="--profile python --start-method spawn"` with `REPS=1`. It writes no timing row.

## Results

Full file (6,990,280 reviews), node fortran, 5 repetitions per row, median time. Every run was
checked against the sequential table (`VALIDATION PASS`). Each worker has one physical core
(2 Slurm CPUs). Jobs: sequential 42614; processes 43156, 43171, 43201, 43217, 43222, 43230.

| Workers | Time (s) | Speedup | Efficiency | Idle share |
|---|---|---|---|---|
| sequential | 2191.5 | 1.00 | | |
| 1 | 2108.7 | 1.04 | 104% | 0.2% |
| 2 | 1070.2 | 2.05 | 102% | 0.8% |
| 4 | 557.0 | 3.93 | 98% | 2.3% |
| 8 | 298.4 | 7.34 | 92% | 4.9% |
| 16 | 176.6 | 12.41 | 78% | 11.3% |
| 32 | 102.5 | 21.39 | 67% | 14.1% |

| Column | Meaning |
|---|---|
| Time | `elapsed_s` = compute + table + write. Starting the pool is not included. |
| Speedup | sequential time / this time. 21.39 means 21 times faster. |
| Efficiency | speedup / workers. 100% = every worker is fully useful. |
| Idle share | part of the workers' time in which they had nothing to do: `idle_s / (workers x compute_s)` |

With 32 workers the job takes 1 min 42 s instead of 36.5 min.

## Why the speedup is 21 and not 32

Up to 8 workers the scaling is almost perfect (92%). After that we lose time in two places.

**1. A part that only one process can do.** Building the final table and writing it are done by
one process, however many workers there are. In the sequential run these stages take 23 s
(table 14.5 s + write 8.5 s), which is 1.05% of its 2191.5 s. With a serial fraction s = 1.05%,
Amdahl's law (Lecture 16) says the speedup with 32 workers can be at most 24.2x. In the pool runs
the same two stages take about 15 s (8 s + 7 s): 0.7% of the one-worker run, but 15% of the
32-worker run, because everything else shrinks and this part does not.

**2. Workers that wait at the end.** We measured 21.4x, under the ceiling of 24.2x. The serial
fraction worked out from the measured speedup (Karp-Flatt) is 1.6% at 32 workers, more than the
1.05% of the serial stages alone. The difference is waiting. There are 80 pieces. With 32 workers
each one gets only 2 or 3 pieces, and the pieces do not cost the same (long reviews take longer).
Some workers finish early and wait for the slowest one. The idle share shows it: 0.2% with
1 worker, 14% with 32. Irene's control runs at 32 workers (weak-scaling input) confirm the cause:

- With 96 pieces (3 full rounds of 32, no empty slot in the last round) the idle share stays at
  19%. So the waiting does not come from empty slots in the last round.
- With 16 MiB pieces (about 9 per worker) the idle share falls from 19% to 6.5%. So it is load
  imbalance, and smaller pieces let the pool even it out.

Computed against the one-worker pool, Karp-Flatt stays between 1.5% and 2.3% at every worker
count, so there is no cost that explodes when workers are added.

## Weak scaling (Irene's runs)

Here every worker gets the same amount of work: 200,000 reviews per worker. If nothing got in the
way, the time would stay at 61 s. Details in [weak_scaling.md](weak_scaling.md).

| Workers | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|---|
| Reviews | 200,000 | 400,000 | 800,000 | 1,600,000 | 3,200,000 | 6,400,000 |
| Time (s) | 61.1 | 73.6 | 82.4 | 84.6 | 97.0 | 96.0 |
| Efficiency | 1.00 | 0.83 | 0.74 | 0.72 | 0.63 | 0.64 |
| Idle share | 0.6% | 17.2% | 11.2% | 12.8% | 17.1% | 18.9% |

The time grows from 61 s to 96 s for the same two reasons as above. The serial part grows with the
problem (the merge goes from 0.1 s to 3.4 s, and the final table has more rows). And the workers
wait for each other: the idle share is 11% to 19% as soon as there is more than one worker. With
16 MiB pieces the 32-worker run takes 82.8 s instead of 96.0 s (efficiency 0.74).

## Where the time goes (profiling)

We profiled the full file with 16 workers (job 43509, `results/final/processes/profiles/python/`).

- **Workers:** almost all the time is inside VADER: `_negation_check` 34%, `str.lower` 28%,
  `_special_idioms_check` 12%. Reading the file and decoding the JSON is about 1%.
- **Main process:** it mostly waits for the workers. Its own work is the merge (6 s), the table
  (8 s) and the write.
- **System calls (10k sample, job 42422):** workers make almost none while scoring.

So the work is CPU-bound Python. More disk speed would not help; more cores do. The profile ran
with `--start-method spawn`, because with fork the workers inherit the profiler of the main process
(Python 3.12) and stop with an error.

## Limitations

- The sequential baseline (job 42614, night of 5 Dec) and the pool runs (6 Dec, node load between
  5 and 56) were measured in different sessions on the same node. The 1-worker pool comes out 4%
  faster than the sequential script, so read the speedups as correct to a few percent, not more.
- One repetition with 4 workers was an outlier (694.6 s against about 557 s). We report the median,
  so it does not change the table.
- The idle share is everything a worker does that is not reading or scoring: waiting for a piece,
  waiting for the slowest worker, sending its result back.
- The profile ran with `spawn`, not with the `fork` of the timed runs, and the profiler slows the
  job a lot (14 min instead of 3). Use its percentages, not its seconds.
- We could not test more than 32 workers (64 CPUs per user).
- Memory: the largest process uses about 5 GB at every worker count (`/usr/bin/time -v`). The job
  asks for 4 GB per worker, with a minimum of 8 GB.
- The file was already in the page cache (`cache=warm`). A first read from disk would be slower.

## What we would change next

- Smaller pieces (16 MiB), so that workers finish closer together.
- Build the final table in parallel, to shrink the serial 15 s.

## Text for the group report (about 200 words)

The process pool cuts the JSON file into 80 pieces of 64 MiB. Each worker receives only the
position of its piece, reads and scores it with VADER, and returns a small table of counters, so
no review text is copied between processes. The main process merges these tables in file order
while the workers keep scoring. We use processes because VADER is pure Python and threads would
share one GIL.

The time fell from 2192 s (sequential) to 102.5 s with 32 workers: a speedup of 21.4 and an
efficiency of 67%. Scaling is close to ideal up to 8 workers (7.3x, 92%). Two things explain the
loss after that. First, building and writing the final table is serial: 23 s in the sequential
run (s = 1.05%), so Amdahl's ceiling at 32 workers is 24.2x. Second, with 80 pieces for 32
workers some workers finish early and wait: worker idle time grows from 0.2% to 14%, which takes
us from 24.2x down to 21.4x (measured serial fraction 1.6%). Smaller pieces reduce the waiting.

Profiling shows that scoring inside VADER is 99% of the worker time and reading is 1%, so the job
is CPU-bound and processes are the right tool.

## Questions and short answers

- **Why not threads?** The GIL lets one thread run Python at a time. Processes each have their own.
- **Why send only positions?** Arguments are copied to the worker. Three numbers are cheap; 5 GB
  of text is not.
- **Why is 1 worker a bit faster than the sequential script?** They read the file with different
  code and ran on different days. 4% is a small measuring difference, not a parallel effect.
- **Why 2 CPUs per worker?** A Slurm CPU is a hardware thread. Two of them are one physical core.
- **Would 64 workers help?** We cannot run it: the limit is 64 CPUs per user, which is 32 workers.
  With s = 1.05%, Amdahl's ceiling for 64 workers is about 38x, and we are already under the
  ceiling at 32 (21.4x of 24.2x), so each extra worker would add less and less.
