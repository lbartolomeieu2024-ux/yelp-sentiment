# Member E: Dask

We implemented Dask with separate processes and one execution thread per worker. Each task reads one Parquet file in 4,096-row batches and uses the shared VADER scoring and aggregation functions. The driver merges partial counters, with at most twice the worker count in outstanding tasks.

Partition tuning used the same seeded 800,000-review sample with four workers and five repetitions. Median times for 8, 16 and 32 files were 84.422, 84.110 and 106.967 seconds. Sixteen files had the lowest observed median and narrowest range. We selected four files per worker as a starting setting for weak-scaling input creation; the 0.4% difference from eight files and varying node load limit causal conclusions.

The scheduled rerun processed the fixed 6,990,280-review, 80-file dataset. Five repetitions at 2, 4, 8, 16 and 32 workers produced median times of 1,417.273, 815.563, 428.592, 219.231 and 128.178 seconds. The 32-worker median was 11.06 times faster than the two-worker median, and doubling from 16 to 32 workers gave 1.71-fold improvement. These ratios use Dask baselines, not sequential execution.

Overnight scheduling did not eliminate contention: variability decreased at four worker counts but increased at two workers. Worker counts ran in a fixed order as node load changed, so the results do not isolate worker-count effects from changing conditions. We retain all trials and the original series.

All 25 rerun profiles report exit status zero. The saved fifth-repetition tables match across 3,404,085 business/month groups. elapsed_s includes compute, table construction and CSV writing, excluding startup and shutdown. Final sequential-relative speedup and efficiency require the group baseline and weak-scaling data.
