# Polars processes

This folder is reserved for the new process experiment. No process campaign
results have been added here yet. The original threaded results remain in
[polars/](../polars/README.md).

The runner is `scripts/run_polars_processes.py`. Each spawned process uses one
computational thread and receives distinct Parquet batches. The full campaign
uses five sequential repetitions and five repetitions at each of 1, 2, 4, 8,
16 and 32 processes.

The output layout is:

```text
timings/job<id>/                 Full dataset timings and resource reports
slurm_logs/                     Full campaign progress and validation logs
code_commit_job<id>.txt          Revision recorded by the campaign
profile/slurm_logs/              Logs from the separate 100k profiling runs
profile/profiles/python/job<id>/ Python profiles and workers.csv
profile/profiles/syscalls/job<id>/ System call profiles
```

`jobs/polars_campaign.sbatch` produces the full dataset outputs. The 100k
profiling runs are submitted separately, or after the campaign in a wrapper
job, using `DATASET=profile` and `OUT=results/final/polars_processes/profile`.
See [profiling instructions](../../../docs/profiling.md).

Large summary tables stay in cluster scratch storage. Input datasets are not
stored here. Process speedups and conclusions will be calculated from the new
measurements after the campaign completes.
