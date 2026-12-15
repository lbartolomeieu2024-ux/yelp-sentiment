"""Convert the JSON-lines reviews to Parquet partitions.

Columns kept: business_id, month (YYYY-MM), stars (int), text.
The file is cut into byte ranges (io_utils), one Parquet part per range.
The output directory must be new or empty.
"""
import argparse
import io
import os
import platform
import time
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from src.io_utils import append_result_row, split_byte_ranges


def convert(input_path, out_dir, chunk_bytes):
    if chunk_bytes < 1:
        raise ValueError("The chunk size must be at least one byte")

    output = Path(out_dir)
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise FileExistsError(f"Choose a new or empty Parquet output directory: {output}")

    size = os.path.getsize(input_path)
    n_batches = max(1, -(-size // chunk_bytes))
    ranges = split_byte_ranges(input_path, n_batches)
    t_read = t_write = 0.0
    n_rows = 0
    output.parent.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(dir=output.parent, prefix=".parquet-") as work_dir,
        open(input_path, "rb") as f,
    ):
        parts = Path(work_dir) / "parts"
        parts.mkdir()
        for i, (a, b) in enumerate(ranges):
            t0 = time.perf_counter()
            f.seek(a)
            block = f.read(b - a)
            df = pl.read_ndjson(io.BytesIO(block)).select(
                "business_id",
                pl.col("date").str.slice(0, 7).alias("month"),
                pl.col("stars").cast(pl.Int8),
                "text",
            )
            t1 = time.perf_counter()
            name = f"part-{i:04d}.parquet"
            df.write_parquet(parts / name, compression="zstd")
            t2 = time.perf_counter()
            t_read += t1 - t0
            t_write += t2 - t1
            n_rows += df.height
        # Publish the entire dataset at once. A competing conversion cannot
        # replace a nonempty directory that another run has already published.
        parts.replace(output)
    return n_rows, t_read, t_write, len(ranges)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True)
    p.add_argument("--output-dir", required=True, help="new or empty directory for the Parquet parts")
    p.add_argument("--chunk-mb", type=float, default=256)
    p.add_argument("--results", default="results/final/conversion.csv")
    a = p.parse_args()
    inp = os.path.expanduser(a.input)
    out = os.path.expanduser(a.output_dir)
    chunk = int(a.chunk_mb * 1024 * 1024)
    t0 = time.perf_counter()
    n_rows, t_read, t_write, n_parts = convert(inp, out, chunk)
    elapsed = time.perf_counter() - t0
    print(f"{n_rows} rows, {n_parts} parts: read+parse {t_read:.1f}s, "
          f"write {t_write:.1f}s, total {elapsed:.1f}s")
    append_result_row(a.results, {
        "version": "to_parquet", "workers": 1, "n_reviews": n_rows,
        "repetition": 1, "elapsed_s": round(elapsed, 3),
        "read_s": round(t_read, 3), "node": platform.node(),
        "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
        "date": date.today().isoformat(),
    })


if __name__ == "__main__":
    main()
