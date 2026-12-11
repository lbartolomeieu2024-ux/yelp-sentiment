# Weak-scaling results

Owner: Irene / shared experiment. Each worker receives 200,000 reviews, giving
six input sizes from 200,000 to 6,400,000 reviews. Sequential runs use one worker
on each size; processes, Dask, Polars threads and Polars processes use 1, 2, 4,
8, 16 and 32 workers on the corresponding sizes. Each configuration has five saved repetitions.

```text
weak/
  inputs.csv                 # input sizes, sampling seed and fingerprints
  conversion.csv             # input conversion measurements
  submitted.csv              # selected job submissions
  n<reviews>/timings/job.../  # active timing CSVs and resource reports
  summaries/                 # existing comparison CSV and plot
  slurm_logs/                # Slurm logs of the Polars processes series (jobs 44562-44588)
```

Automatic weak-scaling analysis reads the active `n<reviews>/` folders. The summary files were regenerated on 6 December 2026 from the processes rerun
with idle measurement, so every processes row comes from the unified code.
They were regenerated again on 11 December 2026 with the Polars processes series,
measured on 10 December after its prediction was committed (`docs/weak_scaling.md`).

See [the weak-scaling workflow](../../../docs/weak_scaling.md) for preparation,
submission and comparison commands. Supporting material that does not fit the
layout belongs in `extra/`, when supplied.
