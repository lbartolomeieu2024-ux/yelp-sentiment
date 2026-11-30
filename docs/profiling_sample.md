# Sequential baseline and profiling

- Scripts: `scripts/run_sequential.py`, `jobs/old/profile.sbatch`, `jobs/old/sequential.sbatch`.
- Input: `sample_100k.json`, 100,000 real Yelp reviews (seed 42, made by B with `make_sample.py`), and the full file (6,990,280 reviews, 5.0 GB).
- Profiling: julia (AMD EPYC 9745, L3 512 MiB), job 29163, 1 CPU, 4 GB.
- Full baseline: 5 repetitions on fortran (AMD EPYC 9755, L3 1 GiB), array job 30095, 1 CPU, 8 GB, 15 Nov 2026. Fortran is the node the parallel versions use. A first pilot run on julia (job 29165, 13 Nov) is kept for comparison.
- Python 3.11.4, vaderSentiment 3.3.2. Thread variables (`OMP_NUM_THREADS` etc.) set to 1.
- Raw results in `results/profile/` and `results/sequential.csv` (one row per run; filter on `node`).

## T(1): the reference for every speedup
**T(1) = 2,781.0 s = 46.4 min** (median of 5 repetitions on fortran, 1 core). Spread: 2,765.9-2,828.2 s (2.2 %).

| Rep | Job | Total (s) | Read (s) | Score (s) | Aggregate (s) | Node load |
|---|---|---|---|---|---|---|
| 1 | 30096 | 2,828.2 | 30.2 | 2,778.1 | 8.86 | 0.01 |
| 2 | 30097 | 2,781.0 | 28.9 | 2,731.8 | 9.14 | 0.01 |
| 3 | 30098 | 2,782.4 | 28.5 | 2,733.0 | 9.40 | 0.01 |
| 4 | 30106 | 2,765.9 | 28.9 | 2,716.6 | 9.03 | 2.82 |
| 5 | 30095 | 2,769.0 | 28.4 | 2,720.1 | 9.13 | 2.82 |
| julia pilot | 29165 | 3,225.3 | 34.0 | 3,169.9 | 9.28 | 8.37 |

- Reps 1-3 ran at the same time, then reps 4-5. Rep 1 is 1.7 % slower than the others for no clear reason; it is kept (it does not change the median).
- The output table is identical on julia and fortran (md5 `be1005e3adc8346deb258b5eaf1308d3`): the sequential result is deterministic.
- julia is 16 % slower than fortran (3,225.3 / 2,781.0 = 1.16): VADER runs at 2,205 reviews/s on julia and 2,559 on fortran. Speedups must compare runs on the same node.

## Is scoring above ~70 % of the time?
Yes: 97.9 % on the 100k sample, 98.2 % on the full dataset.

| Step | 100k, julia (s) | Share | Full, fortran median (s) | Share |
|---|---|---|---|---|
| Startup (imports + VADER lexicon) | 0.02 | ~0 % | 0.02 | ~0 % |
| Read + JSON parse | 0.455 | 1.0 % | 28.9 | 1.04 % |
| Score (VADER + label + counters) | 43.93 | 97.9 % | 2,731.8 | 98.2 % |
| Aggregate (`to_table`) | 0.150 | 0.3 % | 9.13 | 0.33 % |
| Write table + cleanup | 0.319 | 0.7 % | 11.34 | 0.41 % |
| Total | 44.85 | 100 % | 2,781.0 | 100 % |

- Profiling: each mode run 3 times, medians shown. Spread of the full run: 44.74-44.88 s (0.3 %).
- Read-only mode (100k): 0.351 s. Score-only mode (VADER alone): 42.74 s.
- Decision (proposal, Section 4): the process pool parallelizes scoring. Polars or Parquet can save at most the ~1 % spent reading.

## CPU-, I/O- or memory-bound?
CPU-bound.
- `/usr/bin/time -v`, 100k: user 45.29 s, system 0.07 s, elapsed 50.97 s, max RSS 108 MB, 290 voluntary context switches.
- `/usr/bin/time -v`, full dataset (julia pilot): user 3,220.79 s, system 2.58 s, elapsed 3,225.38 s, 99 % CPU, max RSS 3.22 GB.
- `strace -c -f` (100k): 10,806 system calls, 0.005 s in total (0.01 % of the run). Only 3,655 `read` calls: Python reads 8 KB blocks, not one line at a time.
- The "read" step is JSON parsing on the CPU, not waiting for the disk.
- Efficiency = CPU time / (elapsed × AllocCPUS). Slurm gives a whole core (AllocCPUS = 2, two hardware threads), and the sequential program uses one:
  - Profiling run: 45.36 / (50.97 × 2) = 44.5 % (89 % of one thread, lower because of the cold read below).
  - Full baseline (julia pilot): 3,223.37 / (3,225.38 × 2) = 50.0 % (99.9 % of one thread).
- Cold vs warm (100k): the first run read the file in 6.02 s, later runs in 0.35-0.46 s (page cache). Timed runs must warm up the input (`cat file > /dev/null`) or report cold and warm separately.
- Full dataset: no visible cold-read penalty (4.86 µs per review on julia, almost the warm rate of the sample). Either the OS read ahead while VADER was busy, or the file was already in the page cache; we cannot tell which.

## Where inside VADER does the time go?
From `cprofile_top.txt` (100k; cProfile slows Python down 3.8x, so these are shares):
- `polarity_scores`: 98.7 %. `_negation_check`: 52.3 %. Its list comprehension (line 402): 34.8 %. `_special_idioms_check`: 17.7 %.
- 722 million function calls (~7,200 per review). `str.lower` is called 599 million times (~6,000 per review): VADER lowercases the whole review again for every word it checks.
- So the cost grows faster than review length: 20 words 4.1 µs/word, 320 words 14.7 µs/word.
- Pure-Python work holds the GIL: threads cannot help, processes can. Reviews have very different costs, so batch size matters (load imbalance).

## Serial fraction (Amdahl)
Serial part: startup, merge, `to_table`, writing the table. Reading and scoring are split between workers.
- 100k sample (julia): s = (0.02 + 0.150 + 0.319) / 44.87 = 1.1 %.
- Full dataset (fortran, median): s = (0.02 + 9.13 + 11.34) / 2,781.0 = 0.74 %. (julia pilot: 0.67 %; on fortran scoring is faster, so the same serial seconds are a larger share.)

| Workers | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|
| Max speedup, s = 1.1 % (100k) | 2.0 | 3.9 | 7.4 | 13.8 | 23.9 | 37.9 |
| Max speedup, s = 0.74 % (full, fortran) | 2.0 | 3.9 | 7.6 | 14.4 | 26.1 | 43.7 |

Maximum speedup with infinite workers: 1/s ≈ 136. These are upper bounds: they ignore merge time, process startup, pickling and load imbalance. They also assume one worker per physical core: a Slurm CPU is one hardware thread, and Slurm gives whole cores, so N workers need 2N CPUs (or `--hint=nomultithread`). Above 32 workers the job uses both hardware threads of each core.

## Memory (full dataset)
- 3,404,085 (business, month) keys. Counters ~1.75 GB, plus the output table ~1.36 GB while the counters are still in memory, so ~3.2 GB estimated. Measured max RSS (julia pilot): 3.22 GB.
- It would fit in 4 GB with only ~0.8 GB of margin, so the job asks for 8 GB. The peak is in the serial step at the end, not in the scoring.

## Commands to reproduce
```bash
source ~/yelp-venv/bin/activate
cd ~/yelp-sentiment
sbatch jobs/old/profile.sbatch                 # 100k profiling, ~10 min
sbatch --array=1-5 jobs/old/sequential.sbatch  # full baseline on fortran, 5 repetitions, ~47 min each
```

## Open items
- All timed runs of every version on fortran, so speedups use T(1) = 2,781.0 s.
- Process pool (D, fortran, merging results as they arrive): 8 workers on 8 Slurm CPUs (4 physical cores): 633 s, speedup 2,781 / 633 = 4.39x. This is above the Amdahl limit for 4 cores (3.9x), so the second hardware thread of each core adds about 12 %. 16 workers: 365 s, 7.62x. Speedups use medians on both sides.
- Add the merge cost measured by D to the serial fraction.