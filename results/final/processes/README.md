# Processes: full dataset results

Owner: Mario. The selected process campaign is Irene's rerun of 6 December 2026,
on node `fortran`, with 6,990,280 reviews and five repetitions per worker count.

| Workers | Job |
|---|---|
| 1 | 43156 |
| 2 | 43171 |
| 4 | 43201 |
| 8 | 43217 |
| 16 | 43222 |
| 32 | 43230 |

The saved timing baseline is sequential job **42614**, measured on 5 December.
The correctness reference is the sequential output of job **41564**. All 30
selected process logs record successful output validation.

The report is [the multiprocessing notebook](../../../docs/processes_results_report.ipynb).
It retains Mario's implementation choices, pilot observations, scaling analysis,
profiling interpretation and limitations. The historical pilot values used in
that discussion are embedded in the notebook and linked to their source revision.

Current evidence:

- `timings/job<id>/`: selected timing CSVs and resource reports, including job 42614.
- `slurm_logs/`: selected process and weak-scaling logs, plus full profile job 43509.
- `profiles/python/job43509/processes_w16_rep1/`: full dataset Python profile with
  16 workers and `spawn`; validation passed, with cleanup warnings retained.
- `sample/`: the 10k sequential reference measurement and successful Python
  (42421) and syscall (42422) profile evidence.
- `sample/profiles/{python,syscalls}/job45151/` and `job45152/`: the 1,000,000-review profiling
  campaign at 1 to 32 workers with 4 MiB pieces (182 tasks), each run with `workers.csv` and
  `tasks.csv`; logs in `sample/slurm_logs/profile-campaign-*`. These are the profiles used by the
  report. Index: [../profile_campaign/](../profile_campaign/README.md).

`job_log.txt` and `code_commit.txt` are historical provenance records;
the table above identifies the selected rerun.

The combined comparison snapshots remain in `../strong_scaling/`; they are not
regenerated automatically when campaigns change. Large output/reference tables
and Yelp input data remain outside the repository.
