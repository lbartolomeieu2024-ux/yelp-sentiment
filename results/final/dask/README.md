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

## Historical campaign

The Python 3.11 campaign (jobs 42449 to 42453) is documented in
[extra/handover_20261205/](extra/handover_20261205/README.txt). It includes the
original reports, measurements, logs, partition tuning, submission record and
SHA-256 evidence manifest. The historical campaign is not used as current strong-scaling evidence.

The current report is [the Dask notebook](../../../docs/dask_results_report.ipynb).
`extra/` remains excluded from the automatic comparison.
New full-data jobs should use `OUT=results/final/dask`.
