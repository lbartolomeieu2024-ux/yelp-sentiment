# Sequential baseline and profiling

- Scripts: `scripts/run_sequential.py`, `jobs/profile.sbatch`, `jobs/sequential.sbatch`.
- Input: `sample_100k.json`, 100,000 real Yelp reviews (seed 42, made by B with `make_sample.py`), and the full file (6,990,280 reviews, 5.0 GB).
- Node: julia, AMD EPYC 9745 (128 cores, 2 hardware threads per core, L3 512 MiB). Profiling job 29163 (1 CPU, 4 GB), full baseline job 29165 (1 CPU, 8 GB).
- Python 3.11.4, vaderSentiment 3.3.2. Thread variables (`OMP_NUM_THREADS` etc.) set to 1.
- Date: 13 Nov 2026. Raw results in `results/profile/` and `results/sequential.csv` (one row per run).
- Profiling: each mode run 3 times; the numbers below are medians. Spread of the full run: 44.74-44.88 s (0.3 %).

## Is scoring above ~70 % of the time?
Yes: 97.9 % on the 100k sample, 98.3 % on the full dataset.

| Step | 100k sample (s) | Share | Full dataset (s) | Share |
|---|---|---|---|---|
| Startup (imports + VADER lexicon) | 0.02 | ~0 % | 0.02 | ~0 % |
| Read + JSON parse | 0.455 | 1.0 % | 34.0 | 1.05 % |
| Score (VADER + label + counters) | 43.93 | 97.9 % | 3,169.9 | 98.3 % |
| Aggregate (`to_table`) | 0.150 | 0.3 % | 9.3 | 0.29 % |
| Write table + cleanup | 0.319 | 0.7 % | 12.2 | 0.38 % |
| Total | 44.85 | 100 % | 3,225.3 (53.8 min) | 100 % |

- Read-only mode (100k): 0.351 s. Score-only mode (VADER alone): 42.74 s.
- Throughput: 2,276 reviews/s (100k), 2,205 reviews/s (full dataset), 2,340 reviews/s (VADER alone).
- Decision (proposal, Section 4): the process pool parallelizes scoring. Polars or Parquet can save at most the ~1 % spent reading.

## CPU-, I/O- or memory-bound?
CPU-bound.
- `/usr/bin/time -v`, 100k: user 45.29 s, system 0.07 s, elapsed 50.97 s, max RSS 108 MB, 290 voluntary context switches.
- `/usr/bin/time -v`, full dataset: user 3,220.79 s, system 2.58 s, elapsed 3,225.38 s, 99 % CPU, max RSS 3.22 GB.
- `strace -c -f` (100k): 10,806 system calls, 0.005 s in total (0.01 % of the run). Only 3,655 `read` calls: Python reads 8 KB blocks, not one line at a time.
- The "read" step is JSON parsing on the CPU, not waiting for the disk.
- Efficiency = CPU time / (elapsed × AllocCPUS). Slurm gives a whole core (AllocCPUS = 2, two hardware threads), and the sequential program uses one:
  - Profiling run: 45.36 / (50.97 × 2) = 44.5 % (89 % of one thread, lower because of the cold read below).
  - Full baseline: 3,223.37 / (3,225.38 × 2) = 50.0 % (99.9 % of one thread).
- Cold vs warm (100k): the first run read the file in 6.02 s, later runs in 0.35-0.46 s (page cache). That run shows 88 % CPU instead of ~100 %. Timed runs must warm up the input (`cat file > /dev/null`) or report cold and warm separately.
- Full dataset: no visible cold-read penalty. 34.0 s for 5 GB = 4.86 µs per review, almost the warm rate of the sample (4.55 µs). Either the OS read ahead while VADER was busy, or the file was already in julia's page cache; we cannot tell which.

## Where inside VADER does the time go?
From `cprofile_top.txt` (100k; cProfile slows Python down 3.8x, so these are shares):
- `polarity_scores`: 98.7 %. `_negation_check`: 52.3 %. Its list comprehension (line 402): 34.8 %. `_special_idioms_check`: 17.7 %.
- 722 million function calls (~7,200 per review). `str.lower` is called 599 million times (~6,000 per review): VADER lowercases the whole review again for every word it checks.
- So the cost grows faster than review length: 20 words 4.1 µs/word, 320 words 14.7 µs/word.
- Pure-Python work holds the GIL: threads cannot help, processes can. Reviews have very different costs, so batch size matters (load imbalance).

## Serial fraction (Amdahl)
Serial part: startup, merge, `to_table`, writing the table. Reading and scoring are split between workers.
- 100k sample: s = (0.02 + 0.150 + 0.319) / 44.87 = 1.1 %.
- Full dataset (measured): s = (0.02 + 9.28 + 12.20) / 3,225.3 = 0.67 %. Lower than on the sample because the keys grow more slowly than the reviews (3.4 M keys for 7 M reviews, vs 97 k keys for 100 k reviews).

| Workers | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|
| Max speedup, s = 1.1 % (100k) | 2.0 | 3.9 | 7.4 | 13.8 | 23.9 | 37.9 |
| Max speedup, s = 0.67 % (full) | 2.0 | 3.9 | 7.6 | 14.5 | 26.5 | 45.1 |

Maximum speedup with infinite workers: 1/s ≈ 150. These are upper bounds: they ignore merge time, process startup, pickling and load imbalance. Above 32 workers the job uses both hardware threads of each core.

## Full baseline (all 6,990,280 reviews)
- Estimate from the 100k profile: 6,990,280 / 2,276 reviews/s ≈ 51 min. Measured: 53.8 min (above 10 min, no Plan B needed).
- Memory estimate: 3,404,085 (business, month) keys. Counters ~1.75 GB, plus the output table ~1.36 GB while the counters are still in memory, so ~3.2 GB. Measured max RSS: 3.22 GB. It would have fit in 4 GB with only ~0.8 GB of margin, so the job asks for 8 GB. The peak is in the serial step at the end, not in the scoring.
- Halfway (`sstat` at 26:45): 969 MB used, CPU 26:44, so the job was computing, not waiting.
- Rep 1: julia, job 29165, 13 Nov 2026, COMPLETED in 53:45.

## Commands to reproduce
```bash
source ~/yelp-venv/bin/activate
cd ~/yelp-sentiment
sbatch jobs/profile.sbatch                 # 100k profiling, ~10 min
sbatch --array=1-5 jobs/sequential.sbatch  # full baseline, 5 repetitions, ~55 min each
```

## Open items
- Repetitions 2-5 of the full baseline. The median of 5 is T(1), the reference for every speedup.
- Nodes are not identical: fortran and haskell have an EPYC 9755 (1 GiB L3), julia an EPYC 9745 (VADER ~5 % slower). The team should run all timed jobs on one node (proposal: fortran).
- Add the merge cost measured by D to the serial fraction.