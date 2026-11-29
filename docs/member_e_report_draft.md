# Dask report section — replace brackets after cluster measurements

We distributed Parquet parts across Dask worker processes, with one execution
thread per worker. Each task used the shared VADER and aggregation functions,
returning partial counters rather than review text. The driver combined these
with the shared in-place merge. All runs followed the group's common Slurm job,
resource rule, timing stages and results schema.

We compared [partition configurations] on identical seeded reviews and selected
[configuration] using median elapsed time and memory consumption. The chosen
configuration provided [number] parts per worker. We tested 2, 4, 8, 16 and 32
workers with five repetitions each. Median elapsed time changed from [time] to
[time], giving [speedup] against the agreed sequential baseline. [Explain the
observed merge cost, idle-capacity estimate and scheduling overhead.]

For weak scaling, input grew from 200,000 to 6.4 million reviews, keeping 200,000
reviews per worker. Efficiency T(1,n)/T(p,p*n) was [values]. Counts and sentiment
summaries were checked against sequential results, with negligible tolerance for
floating-point summation order.

This is a short report structure, not a completed results section. Insert real
measurements before including it in the group's maximum 1,500-word report.
