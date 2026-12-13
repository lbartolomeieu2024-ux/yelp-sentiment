"""Checks and index of the profiling campaign (jobs/profile_campaign.sbatch).

It never runs a sentiment runner. Subcommands:
  inputs   JSON and Parquet hold exactly the same reviews, in the same order
  tasks    how many tasks every method gets from the sample, per worker count
  record   check one finished profile run and add its row to the campaign index
  done     exit 0 if a combination is already complete in the index (resume)
  summary  check that every requested combination has a complete row
  table    write a Markdown table of the complete runs (worker time, waiting, resources)

Run from the repository root, for example:
  python scripts/validation/profile_campaign.py tasks --json ~/data/yelp/sample_1m.json \
      --parquet ~/data/yelp/sample_1m_parquet_4mb
"""
import argparse
import csv
import hashlib
import json
import math
import os
import pstats
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.io_utils import ranges_for_batch_size  # noqa: E402
from src.reader import read_reviews  # noqa: E402

INDEX_COLUMNS = [
    "campaign", "slurm_job_id", "step", "mode", "method", "workers", "n_reviews", "status",
    "validation", "task_setting", "start_method", "tasks", "workers_active", "reviews_recorded",
    "polarity_scores_calls", "worker_profiles", "wall_clock", "max_rss_kb", "profile_dir",
    "workers_csv", "tasks_csv", "time_v", "log", "warnings", "finished",
]
PARALLEL = ("processes", "dask", "polars", "polars_processes")


def parquet_parts(path):
    source = Path(path).expanduser()
    parts = sorted(source.glob("part-*.parquet")) if source.is_dir() else [source]
    if not parts or any(not part.is_file() for part in parts):
        raise ValueError(f"No Parquet parts found at {source}")
    return parts


def parquet_reviews(path):
    """Yield (business_id, month, stars, text) in part order, like the Parquet runners read them."""
    import pyarrow.parquet as pq
    columns = ["business_id", "month", "stars", "text"]
    for part in parquet_parts(path):
        with pq.ParquetFile(part) as parquet:
            for batch in parquet.iter_batches(batch_size=4096, columns=columns, use_threads=False):
                values = batch.to_pydict()
                yield from zip(*(values[column] for column in columns))


def digest(records):
    """Number of reviews and one SHA-256 over their four fields, in order."""
    sha, count = hashlib.sha256(), 0
    for business, month, stars, text in records:
        sha.update(f"{business}\x1f{month}\x1f{int(stars)}\x1f{text}\x1e".encode("utf-8"))
        count += 1
    return count, sha.hexdigest()


def task_counts(json_path, parquet_path, batch_bytes, batch_rows):
    """Tasks that each method cuts from the sample (Polars threads has no tasks)."""
    import pyarrow.parquet as pq
    rows = [pq.read_metadata(part).num_rows for part in parquet_parts(parquet_path)]
    return {
        "processes": len(ranges_for_batch_size(os.path.expanduser(json_path), batch_bytes)),
        "dask": sum(1 for count in rows if count),
        "polars_processes": sum(math.ceil(count / batch_rows) for count in rows),
    }


def command_inputs(args):
    n_json, sha_json = digest(read_reviews(os.path.expanduser(args.json)))
    n_parquet, sha_parquet = digest(parquet_reviews(args.parquet))
    manifest = {
        "n_reviews_expected": args.n, "seed": args.seed, "source": args.source,
        "json": os.path.expanduser(args.json), "json_bytes": os.path.getsize(os.path.expanduser(args.json)),
        "json_reviews": n_json, "json_sha256_fields": sha_json,
        "parquet": os.path.expanduser(args.parquet), "parquet_parts": len(parquet_parts(args.parquet)),
        "parquet_reviews": n_parquet, "parquet_sha256_fields": sha_parquet,
        "same_reviews": n_json == n_parquet and sha_json == sha_parquet,
        "checked": datetime.now().isoformat(timespec="seconds"),
    }
    if args.manifest:
        Path(args.manifest).parent.mkdir(parents=True, exist_ok=True)
        Path(args.manifest).write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"JSON: {n_json} reviews | Parquet: {n_parquet} reviews in {manifest['parquet_parts']} parts")
    if n_json != args.n or n_parquet != args.n:
        raise SystemExit(f"INPUT CHECK FAILED: expected exactly {args.n} reviews in both inputs")
    if not manifest["same_reviews"]:
        raise SystemExit("INPUT CHECK FAILED: JSON and Parquet do not hold the same reviews in the same order")
    print(f"INPUT CHECK PASS: both inputs hold the same {args.n} reviews (sha256 {sha_json[:16]}...)")


def command_tasks(args):
    counts = task_counts(args.json, args.parquet, args.batch_bytes, args.batch_rows)
    workers = [int(value) for value in args.workers.split()]
    print(f"{'method':<18}{'tasks':>8}  " + "".join(f"{'w' + str(w):>8}" for w in workers) + "   (tasks per worker)")
    for method, tasks in counts.items():
        print(f"{method:<18}{tasks:>8}  " + "".join(f"{tasks / w:>8.1f}" for w in workers))
    print("polars (threads)   no tasks: one table, the Rust engine shares its rows between threads")
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(json.dumps(counts, indent=2) + "\n")
    small = {method: tasks for method, tasks in counts.items() if tasks < args.min_tasks}
    if small:
        raise SystemExit(f"TASK CHECK FAILED: fewer than {args.min_tasks} tasks for {small}; "
                         "use smaller pieces (PROCESS_BATCH_BYTES / CHUNK_MB)")
    print(f"TASK CHECK PASS: every task-based method has at least {args.min_tasks} tasks")


def read_rows(path):
    with open(path, newline="") as stream:
        return list(csv.DictReader(stream))


def inspect_run(args):
    """Collect the facts of one finished run; the row says complete only if every check passes."""
    profile = Path(args.profile_dir)
    time_v = Path(str(profile) + "_time_v.txt")
    log = Path(args.log).read_text(errors="replace") if Path(args.log).is_file() else ""
    report = time_v.read_text(errors="replace") if time_v.is_file() else ""
    problems, warnings = [], []
    row = {name: "" for name in INDEX_COLUMNS}
    row.update(campaign=args.campaign, slurm_job_id=os.environ.get("SLURM_JOB_ID", ""), mode=args.mode,
               method=args.method, workers=args.workers, n_reviews=args.n_reviews,
               task_setting=args.task_setting, start_method=args.start_method,
               profile_dir=str(profile), log=args.log, time_v=str(time_v) if time_v.is_file() else "missing",
               finished=datetime.now().isoformat(timespec="seconds"))
    steps = re.findall(r"^step=(\S+)", log, flags=re.M)
    row["step"] = steps[-1] if steps else ""
    if args.returncode != 0:
        problems.append(f"runner exit status {args.returncode}")
    row["validation"] = "PASS" if "VALIDATION PASS" in log else "missing"
    if row["validation"] != "PASS":
        problems.append("no VALIDATION PASS in the log")
    wall = re.search(r"Elapsed \(wall clock\) time.*?: (\S+)", report)
    rss = re.search(r"Maximum resident set size \(kbytes\): (\d+)", report)
    row["wall_clock"], row["max_rss_kb"] = (wall[1] if wall else ""), (rss[1] if rss else "")
    if not report:
        warnings.append("no time -v report")
    # run.sbatch sends the runner's stderr to the time -v report: keep any warning visible.
    noise = [line.strip() for line in report.splitlines() if re.search(r"Warning|Traceback|Error", line)]
    if noise:
        warnings.append(f"{len(noise)} stderr lines with warnings or errors, first: {noise[0][:160]}")
    if not profile.is_dir():
        problems.append("profile directory missing")
    stage_suffix = ".prof" if args.mode == "python" else ".csv"
    for stage in ("startup", "compute", "table", "write"):
        if profile.is_dir() and not (profile / f"{stage}{stage_suffix}").is_file():
            problems.append(f"stage profile {stage}{stage_suffix} missing")
    workers_csv, tasks_csv = profile / "workers.csv", profile / "tasks.csv"
    row["workers_csv"] = str(workers_csv) if workers_csv.is_file() else "not applicable"
    row["tasks_csv"] = str(tasks_csv) if tasks_csv.is_file() else "not applicable"
    if workers_csv.is_file():
        rows = read_rows(workers_csv)
        reviews = sum(int(item["n_reviews"]) for item in rows if item["n_reviews"].isdigit())
        active = sum(1 for item in rows if item["n_reviews"].isdigit() and int(item["n_reviews"]) > 0)
        row["reviews_recorded"], row["workers_active"] = reviews, active
        if reviews != args.n_reviews:
            problems.append(f"workers.csv records {reviews} reviews, expected {args.n_reviews}")
        if args.method != "polars" and active < args.workers:
            warnings.append(f"only {active} of {args.workers} workers received tasks")
    elif args.method in PARALLEL:
        problems.append("workers.csv missing: worker participation was not recorded")
    if tasks_csv.is_file():
        row["tasks"] = len(read_rows(tasks_csv))
    elif args.method == "sequential":
        row["tasks"] = 1
    if args.mode == "python" and (profile / "score.prof").is_file():
        stats = pstats.Stats(str(profile / "score.prof")).stats
        calls = [(total, primitive) for (_, _, name), (primitive, total, *_rest) in stats.items()
                 if name == "polarity_scores"]
        total, primitive = calls[0] if calls else (0, 0)
        row["polarity_scores_calls"] = total
        row["worker_profiles"] = len(list(profile.glob("worker-*-score.prof")))
        if total != args.n_reviews:
            problems.append(f"score.prof has {total} polarity_scores calls for {args.n_reviews} reviews "
                            "(the profile does not cover every review exactly once)")
        elif primitive != total:
            warnings.append(f"polarity_scores: {primitive} primitive of {total} calls (threads interleaved in one profiler)")
        if args.method in PARALLEL and args.method != "polars" and row["worker_profiles"] == 0:
            problems.append("no individual worker profiles were kept")
    elif args.mode == "python":
        problems.append("score.prof missing: the workers were not profiled")
    if args.mode == "syscalls" and profile.is_dir() and not (profile / "score.csv").is_file():
        problems.append("score.csv missing: the workers were not traced")
    row["status"] = "complete" if not problems else "failed"
    row["warnings"] = " | ".join(problems + warnings)
    return row, problems


def command_record(args):
    row, problems = inspect_run(args)
    index = Path(args.index)
    index.parent.mkdir(parents=True, exist_ok=True)
    new = not index.exists() or index.stat().st_size == 0
    with index.open("a", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=INDEX_COLUMNS, lineterminator="\n")
        if new:
            writer.writeheader()
        writer.writerow(row)
    print(f"INDEX {row['status']}: {args.mode} {args.method} w{args.workers} | validation {row['validation']}"
          f" | workers active {row['workers_active'] or '-'} | reviews {row['reviews_recorded'] or '-'}"
          f" | polarity_scores {row['polarity_scores_calls'] or '-'} | wall {row['wall_clock'] or '-'}")
    if row["warnings"]:
        print(f"  notes: {row['warnings']}")
    if problems:
        raise SystemExit(1)


def command_summary(args):
    latest = {}
    if Path(args.index).is_file():
        for row in read_rows(args.index):
            latest[(row["mode"], row["method"], int(row["workers"]))] = row
    missing = []
    for mode in args.modes.split():
        for method in args.methods.split():
            for workers in ([1] if method == "sequential" else [int(value) for value in args.workers.split()]):
                row = latest.get((mode, method, workers))
                status = row["status"] if row else "missing"
                if status != "complete":
                    missing.append(f"{mode}/{method}/w{workers}: {status}")
    expected = sum(1 if method == "sequential" else len(args.workers.split())
                   for method in args.methods.split()) * len(args.modes.split())
    print(f"CAMPAIGN INDEX: {expected - len(missing)} of {expected} combinations complete ({args.index})")
    for item in missing:
        print(f"  not complete: {item}")
    if missing:
        raise SystemExit(1)
    print("CAMPAIGN COMPLETE: every method, worker count and profiling mode is present and validated")


def command_table(args):
    """One Markdown row per complete run, from the index and each run's workers.csv."""
    latest = {}
    for row in read_rows(args.index):
        if row["status"] == "complete":
            latest[(row["mode"], row["method"], int(row["workers"]))] = row
    number = lambda value: float(value) if value not in ("", "NA") else None
    lines = ["| Mode | Method | Workers | Job | Tasks | Workers with reviews | Worker-seconds | Worker CPU seconds "
             "| Working period (s) | Worker time without a task | Whole run | Max RSS (MB) |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    methods = ["sequential", "processes", "dask", "polars", "polars_processes"]
    for (mode, method, workers), row in sorted(latest.items(), key=lambda item: (
            item[0][0], methods.index(item[0][1]), item[0][2])):
        busy = cpu = period = idle = "-"
        path = Path(row["workers_csv"])      # relative to the repository root
        if path.is_file():
            records = read_rows(path)
            values = {name: [number(item[name]) for item in records] for name in (
                "busy_worker_s", "cpu_worker_s", "first_start_epoch_s", "last_end_epoch_s")}
            complete = {name: bool(items) and None not in items for name, items in values.items()}
            if complete["busy_worker_s"]:
                busy = f"{sum(values['busy_worker_s']):,.1f}"
            if complete["cpu_worker_s"]:
                cpu = f"{sum(values['cpu_worker_s']):,.1f}"
            if complete["first_start_epoch_s"] and complete["last_end_epoch_s"]:
                span = max(values["last_end_epoch_s"]) - min(values["first_start_epoch_s"])
                period = f"{span:,.1f}"
                if complete["busy_worker_s"] and span > 0:
                    idle = f"{100 * (1 - sum(values['busy_worker_s']) / (len(records) * span)):.1f}%"
        rss = f"{int(row['max_rss_kb']) // 1024:,}" if row["max_rss_kb"].isdigit() else "-"
        lines.append(f"| {mode} | {method} | {workers} | {row['slurm_job_id']} | {row['tasks'] or '-'} | "
                     f"{row['workers_active'] or '-'} | {busy} | {cpu} | {period} | {idle} | "
                     f"{row['wall_clock'] or '-'} | {rss} |")
    text = "\n".join(lines) + "\n"
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
        print(f"TABLE: {len(lines) - 2} runs written to {args.output}")
    else:
        print(text, end="")


def command_done(args):
    """Exit 0 when this combination already has a complete row (used to resume a campaign)."""
    if Path(args.index).is_file():
        for row in read_rows(args.index):
            if (row["mode"], row["method"], row["workers"], row["status"]) == (
                    args.mode, args.method, str(args.workers), "complete"):
                raise SystemExit(0)
    raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("inputs")
    p.add_argument("--json", required=True)
    p.add_argument("--parquet", required=True)
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--seed", default="")
    p.add_argument("--source", default="")
    p.add_argument("--manifest")
    p.set_defaults(run=command_inputs)
    p = commands.add_parser("tasks")
    p.add_argument("--json", required=True)
    p.add_argument("--parquet", required=True)
    p.add_argument("--batch-bytes", type=int, default=4 * 1024 * 1024)
    p.add_argument("--batch-rows", type=int, default=1024)
    p.add_argument("--workers", default="1 2 4 8 16 32")
    p.add_argument("--min-tasks", type=int, default=128)
    p.add_argument("--output")
    p.set_defaults(run=command_tasks)
    p = commands.add_parser("record")
    for name in ("--index", "--campaign", "--mode", "--method", "--profile-dir", "--log"):
        p.add_argument(name, required=True)
    p.add_argument("--workers", type=int, required=True)
    p.add_argument("--n-reviews", type=int, required=True)
    p.add_argument("--returncode", type=int, default=0)
    p.add_argument("--task-setting", default="")
    p.add_argument("--start-method", default="")
    p.set_defaults(run=command_record)
    p = commands.add_parser("done")
    p.add_argument("--index", required=True)
    p.add_argument("--mode", required=True)
    p.add_argument("--method", required=True)
    p.add_argument("--workers", type=int, required=True)
    p.set_defaults(run=command_done)
    p = commands.add_parser("summary")
    p.add_argument("--index", required=True)
    p.add_argument("--methods", default="sequential processes dask polars polars_processes")
    p.add_argument("--workers", default="1 2 4 8 16 32")
    p.add_argument("--modes", default="python syscalls")
    p.set_defaults(run=command_summary)
    p = commands.add_parser("table")
    p.add_argument("--index", required=True)
    p.add_argument("--output")
    p.set_defaults(run=command_table)
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
