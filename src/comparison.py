"""Read saved benchmark measurements and summarize their repetitions."""
import pandas as pd
from pathlib import Path

TIMES = ["elapsed_s", "compute_s", "merge_s", "table_s", "write_s", "startup_s",
         "idle_s", "read_s", "score_s", "aggregate_s"]


def load_runs(paths):
    frames = [pd.read_csv(path, dtype={"version": str, "config": str, "node": str,
                                      "cache": str, "cpus": str}).assign(source=str(path))
              for path in paths]
    runs = pd.concat(frames, ignore_index=True)
    for name in ["workers", "n_reviews", "repetition", "node_load"] + TIMES:
        runs[name] = pd.to_numeric(runs[name], errors="coerce") if name in runs else float("nan")
    for name in ["config", "node", "cache", "cpus"]:
        runs[name] = runs[name].fillna("") if name in runs else ""
    return runs


def latest_submissions(runs):
    """Keep the newest job folder per configuration, including incomplete jobs.

    Never fill missing repetitions using an older submission. Recorded run dates
    determine recency; file modification times are a fallback for older CSVs.
    """
    runs = runs.copy()
    runs["job_folder"] = runs["source"].map(lambda value: str(Path(value).parent))
    dates = pd.to_datetime(runs.get("date", pd.Series(index=runs.index, dtype=str)),
                           errors="coerce", utc=True)
    fallback = runs["source"].map(lambda value: Path(value).stat().st_mtime)
    runs["recorded_at"] = dates.astype("datetime64[ns, UTC]").fillna(
        pd.to_datetime(fallback, unit="s", utc=True).astype("datetime64[ns, UTC]"))
    keys = ["version", "config", "workers", "n_reviews", "cache", "node", "cpus"]
    submissions = runs.groupby(keys + ["job_folder"], dropna=False)["recorded_at"].max().reset_index()
    latest = submissions.sort_values(["recorded_at", "job_folder"]).drop_duplicates(keys, keep="last")
    return runs.merge(latest[keys + ["job_folder"]], on=keys + ["job_folder"], how="inner").drop(columns="recorded_at")


def summarize_runs(runs, keys, metric="elapsed_s"):
    """Use elapsed medians; reject duplicates rather than silently pooling retries."""
    runs = runs.copy()
    valid = (runs[metric].gt(0) & runs[metric].lt(float("inf"))
             & runs["repetition"].ge(1)
             & runs["repetition"].eq(runs["repetition"].round()))
    if not valid.all():
        raise ValueError("Measurements need positive finite times and integer repetition numbers >= 1")
    if runs.duplicated(keys + ["repetition"]).any():
        raise ValueError("Duplicate repetitions: select one experiment using --runs; do not pool retries")
    aggregations = dict(
        runs=("repetition", "nunique"), median_s=(metric, "median"),
        min_s=(metric, "min"), max_s=(metric, "max"),
        load_max=("node_load", "max"),
        nodes=("node", lambda s: "+".join(sorted(set(s) - {""}))),
    )
    for name in TIMES:
        if name != "elapsed_s":
            aggregations[name] = (name, "median")
    if "n_reviews" not in keys:
        aggregations["n_reviews"] = ("n_reviews", "first")
    if "source" in runs:
        aggregations["job_folders"] = ("source", lambda s: ";".join(sorted({str(Path(p).parent) for p in s})))
    return runs.groupby(keys, sort=True, dropna=False).agg(**aggregations).reset_index()


def comparison_table(runs, metric="elapsed_s", min_runs=5):
    """Compare a fixed input size with its sequential one-worker median."""
    runs = runs[runs["version"] != "to_parquet"]
    keys = ["version", "config", "workers", "n_reviews", "cache", "node", "cpus"]
    table = summarize_runs(runs, keys, metric)
    table["complete"] = table["runs"] >= min_runs
    table["baseline_s"] = float("nan")
    table["speedup"] = float("nan")
    table["status"] = "incomplete repetitions"
    for index, row in table.iterrows():
        if not row["complete"]:
            continue
        candidates = table[(table["version"] == "sequential") & (table["workers"] == 1)
                           & (table["n_reviews"] == row["n_reviews"])
                           & (table["cache"] == row["cache"]) & (table["node"] == row["node"])]
        # Configurations are engine-specific. The timing/warm-up protocol must match.
        protocol = ";".join(row["config"].split(";")[:2])
        candidates = candidates[candidates["config"].map(
            lambda value: ";".join(value.split(";")[:2])) == protocol]
        if len(candidates) != 1:
            table.at[index, "status"] = "missing or ambiguous sequential baseline"
        elif not candidates.iloc[0]["complete"]:
            table.at[index, "status"] = "incomplete sequential baseline"
        else:
            baseline = candidates.iloc[0]["median_s"]
            table.at[index, "baseline_s"] = baseline
            table.at[index, "speedup"] = baseline / row["median_s"]
            table.at[index, "status"] = "ok"
    return table
