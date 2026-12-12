# Dask Python 3.12 supporting material

This folder contains Salim's supporting records for the campaign of 7 and
8 December 2026. Active timings, logs, profiles and summaries are under the
[standard Dask results folder](../../README.md).

- `Validation_Index.csv`: 30 full-output checks and both sample profile checks.
- `Resource_Log_Index.csv`: full-run resource reports. Paths in both indexes
  resolve from `results/final/dask/`.
- `Python_Profile_*` and `Syscall_Profile_All_Stages.csv`: derived profile exports.
- `evidence/campaign/preflight/`: small validation measurements.
- `evidence/campaign/scripts/`, `state/` and completion markers: original campaign machinery.
- `evidence/campaign/settings.txt`: correctness reference paths and launch settings.
- `evidence/campaign/disputed_*.csv`: retained comparison evidence.
- `Salim_Dask_Final_Report.*`: original Markdown, PDF and RTF report copies.
- `Group_Message.txt`: the original handover message.
- `build_handover.py`: the original packaging helper for the original campaign layout.

The packaging helper is retained as supporting source, rather than the current
analysis entry point. Its audit also requires the original `environment.json`,
which is not present. `Analysis_Checks.json` is likewise named in the original
manifest but absent. Use the Dask notebook for the current report, or
`python scripts/analysis/strong_scaling_all.py` from the repository root for
the combined comparison.

`Evidence_SHA256.csv` records existing files using paths relative to the Dask
results root. `Evidence_SHA256_original.csv` preserves the supplied package
manifest and its original path names.
