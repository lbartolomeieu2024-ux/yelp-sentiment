# Profiling campaign: 1,000,000 reviews, every method and worker count

One consistent set of profiles for the five implementations, made on 13 December 2026 on
`fortran` with `jobs/profile_campaign.sbatch` (see [docs/profiling.md](../../../docs/profiling.md)).

- **Input:** the same random sample of 1,000,000 reviews for every run (`make_sample --seed 2026`),
  as JSON and as Parquet cut with `--chunk-mb 4` (182 parts). `inputs.json` records the check that
  both hold the same reviews in the same order.
- **Runs:** sequential, and processes, Dask, Polars threads and Polars processes at 1, 2, 4, 8, 16
  and 32 workers, each once with cProfile (`python`) and once with `strace` (`syscalls`): 50
  profiled runs. Job 45151 ran the 1 to 16 worker runs and job 45152 the 32-worker runs, one
  run at a time, with two Slurm CPUs per worker.
- **Validation:** every run was compared with a normal sequential run of the same sample
  (created by job 45151) and passed.
- **Not benchmarks:** profiling slows the code (cProfile about four times), so these times are
  diagnostics. No run added a timing row; the strong- and weak-scaling results are unchanged.

| File | Contents |
|---|---|
| `campaign_index.csv` | One row per run: job and step, task setting, start method, validation, tasks, workers that received work, reviews recorded, `polarity_scores` calls, resource figures and the paths of the profile, `workers.csv`, `tasks.csv`, resource report and log |
| `summary.md` | Table made from the index and the `workers.csv` files: `python scripts/validation/profile_campaign.py table --index results/final/profile_campaign/campaign_index.csv --output results/final/profile_campaign/summary.md` |
| `inputs.json` | Review counts and SHA-256 of both inputs |
| `tasks.json` | Number of tasks of each method and tasks per worker |
| `job<id>.campaign.sbatch`, `job<id>.environment.txt` | The submitted script, settings, code revision and package versions of each job |

The profiles themselves are next to each approach's earlier profiles, in new `job45151` and
`job45152` folders:

| Method | Profiles | Task setting |
|---|---|---|
| sequential | `results/sequential/profiles/{python,syscalls}/` | one process |
| processes | `results/final/processes/sample/profiles/{python,syscalls}/` | 4 MiB JSON pieces, 182 tasks (the benchmark uses 64 MiB) |
| dask | `results/final/dask/sample/profiles/{python,syscalls}/` | one task per Parquet part (182), 4,096-row batches, 3,072 MiB per worker |
| polars (threads) | `results/final/polars/sample/profiles/{python,syscalls}/` | one table shared by the Rust threads |
| polars_processes | `results/final/polars_processes/profile/profiles/{python,syscalls}/` | slices of at most 1,024 reviews, 1,078 tasks |

Each parallel run folder has `workers.csv` (one row per worker process or thread) and, for the
task-based methods, `tasks.csv` (one row per task). `NA` marks a value that the method cannot
record. Worker-seconds are the task durations added over all workers; they are not elapsed time.

## Notes on individual runs

- **Dask, 32 workers, syscall mode:** 31 of the 32 workers received tasks, and the resource report
  contains Dask heartbeat messages (`CommClosedError`) printed while the cluster was closing. The
  run exited with status 0, recorded all 1,000,000 reviews and passed validation.
- **Polars threads:** every Python-mode run took about 25 minutes whatever the thread count,
  consistent with its benchmark speedup of about 1.
- Every other run finished without warnings. All Python-mode runs recorded exactly 1,000,000
  `polarity_scores` calls, including Dask (the 10,027 calls of the earlier 10,000-review Dask
  profile came from Python 3.12's process-wide profiler, see `docs/profiling.md`).
- The campaign ran as two consecutive jobs that share this index (45151, then 45152 for the
  32-worker runs). They never ran at the same time.
