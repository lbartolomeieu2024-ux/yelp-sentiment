# Polars ? full-data results

Owner: Gui.

Campaign: Slurm job 42442, node fortran.
Full dataset: 6,990,280 reviews.

Five repetitions each:
- Sequential: one worker.
- Polars: 1, 2, 4, 8, 16 and 32 threads.

All 35 measurements completed successfully.
The first sequential run created the reference.
All 34 subsequent measurements passed validation across
3,404,085 business/month groups.

Files:
- timings/job42442/: raw timings and resource reports.
- slurm_logs/: campaign progress and validation logs.
- code_commit.txt: code revision used for the experiments.
- job_log.txt: Slurm accounting.

Strong-scaling summaries and profiling are not included yet.
Large result tables remain in cluster scratch storage.
Yelp input data is not included.
