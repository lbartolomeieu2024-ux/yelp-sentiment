Counts are calls overlapping each stage; a blocking call can touch multiple stages.
traced_s sums overlapping syscall duration across traced threads/processes; it is not wall time.
Nested and worker-local stages override enclosing driver stages. Background activity uses the driver stage.
Unmarked warm-up, validation, imports and shutdown are excluded. Marker writes are excluded.
Tracing adds overhead. Raw trace is temporary and deleted after summaries are generated.
