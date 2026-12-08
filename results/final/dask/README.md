# Dask: full-data results

Dask version, run on node `fortran` with the full Yelp file (6,990,280 reviews) and five
repetitions at 1, 2, 4, 8, 16 and 32 workers (30 measurements).

## Current campaign

The selected campaign is stored in `python312_20261208/`, run under Python 3.12 so that the
output can be compared exactly with the Python 3.12 sequential reference. All 30 outputs
were validated against the full sequential table.

| Workers | Job |
|---|---|
| 1 | 43625 |
| 2 | 43657 |
| 4 | 43723 |
| 8 | 43732 |
| 16 | 43740 |
| 32 | 43745 |

- `python312_20261208/evidence/campaign/w<workers>/timings/job<id>/`: timing CSVs and
  resource reports of each configuration.
- `python312_20261208/README.md`: summary table, validation index and rebuild instructions.
- `python312_20261208/Validation_Index.csv`: one line per validated output.
- Sample Python and syscall profiles are in `python312_20261208/evidence/campaign/sample/`.

The speedups against the sequential baseline are in `../strong_scaling/`.

## Earlier campaign (superseded)

Jobs 42449 to 42453 (2, 4, 8, 16 and 32 workers, five repetitions each) were run under
Python 3.11. VADER scores are sums of floating-point numbers, so their outputs differ in the
last digits from the Python 3.12 reference (on a near-zero review the sign even flips) and
do not validate against it. They are kept for reference only:

- `timings/job<id>/runs.csv`: the original five-row measurement file, unchanged.
- `timings/job<id>/*_time_v.txt`: unchanged resource reports.
- `slurm_logs/`: original campaign logs, including validation job 42454.
- `job_log.txt`: a copy of the supplied submission TSV, not fresh Slurm accounting.
- `summaries/`: copies of the supplied CSV tables and figure exports.
- `extra/handover_20261205/`: the complete original handover, unchanged. Its relative
  evidence paths and SHA256 manifest remain valid.

The analysis scripts keep the newest job of each configuration, so the earlier campaign is
replaced automatically by the Python 3.12 one. `extra/` is excluded from the automatic
comparison.

New full-data jobs should use `OUT=results/final/dask`.
