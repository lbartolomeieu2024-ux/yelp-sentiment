# Member E - Dask Python 3.12 validated results

Primary campaign: 7-8 December 2026. **30 full-data Dask outputs passed canonical validation against the full sequential reference** (five runs each at 1, 2, 4, 8, 16 and 32 workers). Both Python and syscall profiles on the matching 10k sample also passed validation.

Median seconds: w1 2202.792; w2 1204.024; w4 626.600; w8 310.248; w16 175.775; w32 103.344.

The 32-worker result is 21.32x faster than one-worker Dask. Do not label this as a speedup against the standalone sequential implementation.

Use the [full handover](../results/final/dask/python312_20261208/Salim_Dask_Final_Report.md), [PDF](../results/final/dask/python312_20261208/Salim_Dask_Final_Report.pdf), [timing CSV](../results/final/dask/python312_20261208/Dask_All_30_Runs.csv), [summary](../results/final/dask/python312_20261208/Dask_Strong_Scaling_Summary.csv) and [validation index](../results/final/dask/python312_20261208/Validation_Index.csv). Raw Slurm logs, profiles, resource logs, environment and experiment scripts are included in that folder.

This campaign uses Python 3.12.15, Dask/distributed 2026.8.0 and VADER 3.3.2 at code commit 06246e4ac84bc8c3fa3803a86df88bcc9fe5bc3b. It replaces the earlier Python 3.11 campaign as the primary Dask strong-scaling evidence. Keep historical runs separate. Old cross-worker validation alone does not establish agreement with sequential.

The compact handover excludes the large CSV output tables and sequential references. Original cluster logs establish that every output was validated with src/validation.py; local analysis audits those logs and timing records rather than repeating the large comparisons. The full tables remain on the cluster.

Profiling is diagnostic and separate from benchmark timings. A w16 repetition-5 scheduler-heartbeat warning is retained; that run passed validation and exited 0. See the report for timing boundaries, shared-node load variation and profiling limitations.
