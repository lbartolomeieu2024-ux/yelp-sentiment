# Weak-scaling results

Owner: Irene / shared experiment. Each worker receives 200,000 reviews, giving
six input sizes from 200,000 to 6,400,000 reviews. Sequential runs use one worker
on each size; processes, Dask and Polars use 1, 2, 4, 8, 16 and 32 workers on
the corresponding sizes. Each configuration has five saved repetitions.

```text
weak/
  inputs.csv                 # input sizes, sampling seed and fingerprints
  conversion.csv             # input conversion measurements
  submitted.csv              # selected job submissions
  n<reviews>/timings/job.../  # active timing CSVs and resource reports
  summaries/                 # existing comparison CSV and plot
  old/contended/              # former weak_contended campaign
  old/contended_2/            # former weak_contended_2 campaign
```

The two archived campaigns and their submission records are preserved unchanged.
Automatic weak-scaling analysis reads the direct `n<reviews>/` folders; archives
are available only when selected explicitly. The summary files were regenerated on 6 December 2026 from the processes rerun
with idle measurement, so every processes row comes from the unified code.

See [the weak-scaling workflow](../../../docs/weak_scaling.md) for preparation,
submission and comparison commands. Supporting material that does not fit the
layout belongs in `extra/`, when supplied.
