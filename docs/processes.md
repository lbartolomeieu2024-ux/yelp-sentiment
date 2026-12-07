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

**1. A part that only one process can do.** Building the final table (about 8 s) and writing it
(about 7 s) always take about 15 s, with 1 worker or with 32. In the one-worker run 15 s is 0.7%
of the time. In the 32-worker run it is 15% of the time. This is Amdahl's law (Lecture 16): the
serial part stays the same size while everything else shrinks. From the measured times, the serial
fraction is about 2% at every worker count (Karp-Flatt: 1.5% to 2.3%). It does not grow, so there
is no hidden cost that gets worse with more workers. With 2% serial, Amdahl gives about 20x for 32
workers, close to what we measured.

**2. Workers that wait at the end.** There are 80 pieces. With 32 workers each one gets only 2 or
3 pieces, and the pieces do not cost the same (long reviews take longer). Some workers finish
early and wait for the slowest one. The idle share shows it: 0.2% with 1 worker, 14% with 32.
Irene's control runs confirm the cause: with 16 MiB pieces (about 9 per worker) the idle share
at 32 workers falls from 19% to 6.5% in the weak-scaling runs.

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
loss after that. First, building and writing the final table takes about 15 s in one process, which
is 0.7% of the one-worker run but 15% of the 32-worker run. The serial fraction stays near 2% at
every worker count, as Amdahl's law assumes. Second, with 80 pieces for 32 workers some workers
finish early and wait: worker idle time grows from 0.2% to 14%. Smaller pieces reduce it.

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
  With 2% serial, Amdahl gives about 28x for 64 workers, so each extra worker would add little.
