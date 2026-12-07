# Process-pool report section (Member D, Mario)

Numbers come from the processes campaign rerun on 6 Dec with worker idle time measured
(jobs 43156, 43171, 43201, 43217, 43222, 43230; `results/final/processes/timings/`) and the
overnight sequential baseline (job 42614, median 2191.5 s). Full Yelp file, 6,990,280 reviews,
node fortran, five repetitions per configuration, every output validated against the sequential
table.

## Draft text (~390 words)

The process pool splits the 5.3 GB JSON file into 64 MiB byte ranges aligned to line boundaries
(80 tasks). Each worker receives only `(path, start, end)`, reads and scores its own range with
VADER and returns small per-(business, month) counters, so no review text crosses process
boundaries. The driver merges the partial tables in range order with the shared in-place merge as
they arrive, which keeps the output deterministic and overlaps most of the merge with scoring.
Numeric libraries are limited to one thread per process, and each worker gets one physical core
(two Slurm CPUs).

Elapsed time fell from 2108.7 s with one worker to 102.5 s with 32, a speedup of 21.4× against
the sequential program (20.6× against the one-worker pool) and 67% efficiency. Scaling is close
to linear up to 8 workers (7.3×, 92%) and then flattens. The Karp–Flatt serial fraction stays
between 1.5% and 2.3% at every worker count, so the loss is explained by a constant serial part
rather than by overheads that grow with the pool. That serial part is visible in the stage
timings: building and writing the final table (≈15 s) and the merge (≈5 s) do not shrink with
workers, so they are 1% of the one-worker run but about 20% of the 32-worker run.

The second loss is load imbalance. Measured worker idle time rises from 0.2% of worker capacity
with one worker to 14% with 32 (19% in the weak-scaling runs). With 80 tasks, 32 workers get only
2.5 tasks each, so the slowest task decides when the pool finishes. Irene's control runs confirm
this: forcing 96 tasks did not change idle time, while 16 MiB tasks (about nine per worker)
reduced it to 6.5% and raised weak-scaling efficiency at 32 workers from 0.64 to 0.74.

Profiling the full file with 16 workers confirms that the work is CPU-bound Python inside VADER:
`_negation_check` (34%), `str.lower` (28%, 42 billion calls) and `_special_idioms_check` (12%)
dominate scoring, reading and JSON parsing are about 1% of worker time, and workers make almost
no system calls while scoring (sample syscall profile). The driver spends its compute stage
waiting for results; its own work is the merge (6 s), building the table (8 s) and writing it.
Processes are therefore the right tool: each worker has its own interpreter and GIL.

## Numbers for tables and slides

| Workers | Median elapsed (s) | Speedup vs sequential | Efficiency | Karp–Flatt e (vs 1 worker) | Idle share | Merge (s) |
|---|---|---|---|---|---|---|
| sequential | 2191.5 | 1.00 | — | — | — | — |
| 1 | 2108.7 | 1.04 | 104% | — | 0.2% | 5.3 |
| 2 | 1070.2 | 2.05 | 102% | 1.5% | 0.8% | 5.2 |
| 4 | 557.0 | 3.93 | 98% | 1.9% | 2.3% | 6.0 |
| 8 | 298.4 | 7.34 | 92% | 1.9% | 4.9% | 5.5 |
| 16 | 176.6 | 12.41 | 78% | 2.3% | 11.3% | 4.5 |
| 32 | 102.5 | 21.39 | 67% | 1.8% | 14.1% | 4.9 |

- Idle share = `idle_s / (workers × compute_s)`, median of five repetitions.
- Karp–Flatt e = (1/S − 1/p) / (1 − 1/p), with S against the one-worker pool.
- Weak scaling (Irene's runs, 200,000 reviews per worker): efficiency 1.00, 0.83, 0.74, 0.72,
  0.63, 0.64 for 1–32 workers; idle share 0.6% → 18.9%.
- The 1-worker pool is ~4% faster than the sequential script. They use different reading code
  paths and ran on different days (sequential 5 Dec at night, pool 6 Dec), so this is a small
  implementation/measurement difference, not a parallel effect; speedups against the one-worker
  pool are given as well.

## Profiling evidence

- Full data, 16 workers, `--profile python` (job 43509, `results/final/processes/profiles/python/job43509/`,
  VALIDATION PASS). Run with `--start-method spawn`: with fork the workers inherit the driver's
  active cProfile on Python 3.12 and fail ("Another profiling tool is already active").
  Worker score stage, summed over workers: 10,723 s; read stage: 141 s (includes profiler
  overhead). Driver: merge 6.0 s, table 8.2 s, write 14.1 s (profiled), compute stage almost
  entirely `poll` (waiting for workers) plus 2.6 s unpickling partial results.
- 10k sample, 4 workers: python profile job 42421 (same ranking), syscall profile job 42422 (the
  driver waits in futex/poll; workers read each range in a few large `read` calls).

## Points to explain in the presentation

1. Why processes and not threads: VADER is pure Python, so threads would share one GIL.
2. Why only byte offsets are sent: copying review text to workers would cost more than scoring.
3. Why the speedup flattens: constant serial stages (table, write, merge ≈ 20 s) and load
   imbalance with few large tasks at 32 workers.
4. What we would change next: smaller tasks (16 MiB) and building the final table in parallel.
