# Sequential baseline and profiling

- Scripts: `scripts/run_sequential.py`, `jobs/profile.sbatch`, `jobs/sequential.sbatch`.
- Input: `sample_100k.json`, 100,000 real Yelp reviews (seed 42, made by B with `make_sample.py`).
- Node: julia, AMD EPYC 9745 (128 cores, 2 hardware threads per core, L3 512 MiB). Job 29163, 1 CPU, 4 GB.
- Python 3.11.4, vaderSentiment 3.3.2. Thread variables (`OMP_NUM_THREADS` etc.) set to 1.
- Date: 13 Nov 2026. Raw results in `results/profile/` (one row per run in `profile_runs.csv`).
- Each mode was run 3 times; the numbers below are medians. Spread of the full run: 44.74-44.88 s (0.3 %).

## Is scoring above ~70 % of the time?
Yes: 97.9 %.

| Step | Seconds | Share |
|---|---|---|
| Startup (imports + VADER lexicon) | 0.02 | ~0 % |
| Read + JSON parse | 0.455 | 1.0 % |
| Score (VADER + label + counters) | 43.93 | 97.9 % |
| Aggregate (`to_table`) | 0.150 | 0.3 % |
| Write table + cleanup | 0.319 | 0.7 % |
| Total | 44.85 | 100 % |

- Read-only mode: 0.351 s. Score-only mode (VADER alone): 42.74 s.
- Throughput: 2,276 reviews/s (full run), 2,340 reviews/s (VADER alone).
- Decision (proposal, Section 4): the process pool parallelizes scoring. Polars or Parquet can save at most the 1 % spent reading.

## CPU-, I/O- or memory-bound?
CPU-bound.
- `/usr/bin/time -v`: user 45.29 s, system 0.07 s, elapsed 50.97 s, max RSS 108 MB, 290 voluntary context switches.
- `strace -c -f`: 10,806 system calls, 0.005 s in total (0.01 % of the run). Only 3,655 `read` calls: Python reads 8 KB blocks, not one line at a time.
- The "read" step is JSON parsing on the CPU, not waiting for the disk.
- Efficiency = CPU time / (elapsed × AllocCPUS). Slurm gives a whole core (AllocCPUS = 2, two hardware threads), and the sequential program uses one:
  - Profiling run (`time -v`): 45.36 / (50.97 × 2) = 44.5 % (89 % of one thread, lower because of the cold read below).
  - Full baseline, halfway (`sstat`, job 29165): 1,604 / (1,605 × 2) = 50.0 % (99.9 % of one thread).
- Cold vs warm: the first run read the file in 6.02 s, later runs in 0.35-0.46 s (page cache). That run shows 88 % CPU instead of ~100 %. Timed runs must warm up the input (`cat file > /dev/null`) or report cold and warm separately.

## Where inside VADER does the time go?
From `cprofile_top.txt` (cProfile slows Python down 3.8x, so these are shares):
- `polarity_scores`: 98.7 %. `_negation_check`: 52.3 %. Its list comprehension (line 402): 34.8 %. `_special_idioms_check`: 17.7 %.
- 722 million function calls (~7,200 per review). `str.lower` is called 599 million times (~6,000 per review): VADER lowercases the whole review again for every word it checks.
- So the cost grows faster than review length: 20 words 4.1 µs/word, 320 words 14.7 µs/word.
- Pure-Python work holds the GIL: threads cannot help, processes can. Reviews have very different costs, so batch size matters (load imbalance).

## Serial fraction (Amdahl)
Serial part: startup, merge, `to_table`, writing the table. Reading and scoring are split between workers.
- 100k sample: s = (0.02 + 0.150 + 0.319) / 44.87 = 1.1 %.
- Full dataset (estimate): `to_table` + write grow with the keys (3,404,085), about 16.5 s out of ~52 min, so s ≈ 0.5 %.

| Workers | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|
| Max speedup, s = 1.1 % | 2.0 | 3.9 | 7.4 | 13.8 | 23.9 | 37.9 |
| Max speedup, s = 0.5 % | 2.0 | 3.9 | 7.7 | 14.8 | 27.5 | 48.0 |

These are upper bounds: they ignore merge time, process startup, pickling and load imbalance. Above 32 workers the job uses both hardware threads of each core.

## Full baseline (all 6,990,280 reviews)
- Estimate: 6,990,280 / 2,276 reviews/s ≈ 52 min (above 10 min, no Plan B needed).
- Memory: 3,404,085 (business, month) keys. Counters ~1.75 GB, plus the output table ~1.36 GB while the counters are still in memory, so the peak is ~3.2 GB. The job asks for 8 GB. The peak is in the serial step at the end, not in the scoring.
- Halfway (`sstat` at 26:45): 969 MB used, CPU 26:44, so the job was computing, not waiting.
- Rep 1 (julia, job 29165): ___ min, max RSS ___ GB, read ___ s (cold).

## Commands to reproduce
```bash
source ~/yelp-venv/bin/activate
cd ~/yelp-sentiment
sbatch jobs/profile.sbatch                 # 100k profiling, ~10 min
sbatch --array=1-5 jobs/sequential.sbatch  # full baseline, 5 repetitions, ~55 min each
```

## Open items
- 5 repetitions of the full baseline (rep 1 running, job 29165).
- Nodes are not identical: fortran and haskell have an EPYC 9755 (1 GiB L3), julia an EPYC 9745 (VADER ~5 % slower). The team should run all timed jobs on one node (proposal: fortran).
- Add the merge cost measured by D to the serial fraction.