# Dask Python 3.12 - completed campaign

Start with Salim_Dask_Final_Report.pdf (three pages) or the editable RTF/Markdown version.

| Workers | Allocated CPUs | Runs | Median (s) | Min-max (s) | Speedup vs Dask w1 | Efficiency |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 5 | 2,202.792 | 2,198.402-2,244.028 | 1.00x | 100.0% |
| 2 | 4 | 5 | 1,204.024 | 1,141.622-1,357.535 | 1.83x | 91.5% |
| 4 | 8 | 5 | 626.600 | 614.045-654.741 | 3.52x | 87.9% |
| 8 | 16 | 5 | 310.248 | 309.623-312.953 | 7.10x | 88.8% |
| 16 | 32 | 5 | 175.775 | 174.498-181.475 | 12.53x | 78.3% |
| 32 | 64 | 5 | 103.344 | 101.109-108.296 | 21.32x | 66.6% |

Speedup baseline: one-worker Dask, not standalone sequential.

Dask_All_30_Runs.csv preserves raw timing values (including intentional NaN subdivisions). Dask_Strong_Scaling_Summary.csv contains recomputed descriptive statistics. Validation_Index.csv maps 30 full checks and both profile checks to original logs. Analysis_Checks.json records audit checks and material limitations. evidence/campaign preserves the supplied evidence except generated Python bytecode. The large saved output tables, sequential references, raw review corpus and converted sample input are intentionally not included.

Full reference: `/home/pc44/scratch/yelp_tables/job41564/sequential_w1_rep1.csv`. Sample reference: `/home/pc44/scratch/yelp_tables/job42419/sequential_w1_rep1.csv`.

Rebuild: `python build_handover.py --source evidence/campaign --output rebuilt`. Requires Python 3.10+, matplotlib and reportlab. No VADER scoring or Slurm submission occurs.

Profile files are diagnostic only. See evidence/campaign/sample/profiles/syscalls/job43750/dask_w4_rep1/README.txt for tracing semantics. A scheduler-heartbeat warning appears in the w16 rep5 resource log, which also records exit status 0; that output passed validation.
