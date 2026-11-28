"""I/O helpers shared by the parallel versions."""
import csv
import fcntl
import json
import math
import os

RESULT_COLUMNS = [
    "version", "workers", "n_reviews", "repetition", "elapsed_s",
    "read_s", "score_s", "aggregate_s", "startup_s", "compute_s",
    "merge_s", "table_s", "write_s", "idle_s", "config", "cpus", "cache",
    "node", "slurm_job_id", "node_load", "date",
]


def split_byte_ranges(path, n_batches):
    """Disjoint byte ranges covering the file; each starts and ends on a line."""
    size = os.path.getsize(path)
    offsets = [0]
    with open(path, "rb") as f:
        for i in range(1, n_batches):
            f.seek(size * i // n_batches)
            f.readline()                  # advance to the next line start
            offsets.append(f.tell())
    offsets.append(size)
    return [(a, b) for a, b in zip(offsets, offsets[1:]) if b > a]


def ranges_for_batch_size(path, batch_bytes):
    """Same, choosing the number of batches from a size in bytes."""
    n = max(1, math.ceil(os.path.getsize(path) / batch_bytes))
    return split_byte_ranges(path, n)


def read_range(path, start, end):
    """Yield the raw lines (bytes) whose first byte is in [start, end)."""
    pos = start
    with open(path, "rb") as f:
        f.seek(start)
        while pos < end:
            line = f.readline()
            if not line:
                break
            pos += len(line)
            yield line


def read_reviews_range(path, start, end):
    """Like reader.read_reviews, but only for one byte range."""
    for line in read_range(path, start, end):
        r = json.loads(line)
        yield (r["business_id"], r["date"][:7], int(r["stars"]), r["text"])


def append_result_row(path, row):
    """Append one dict to a CSV; header only if the file is new.
    An exclusive file lock makes concurrent appends safe."""
    with open(path, "a", newline="") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            w = csv.DictWriter(f, fieldnames=RESULT_COLUMNS, lineterminator="\n")
            if os.fstat(f.fileno()).st_size == 0:
                w.writeheader()
            w.writerow({k: row.get(k, "") for k in RESULT_COLUMNS})
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)
