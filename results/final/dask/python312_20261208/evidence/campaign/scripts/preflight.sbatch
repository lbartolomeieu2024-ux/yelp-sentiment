#!/bin/bash
set -euo pipefail
cd "$DASK312_CODE"
command -v strace >/dev/null || { echo 'ERROR: strace is unavailable.'; exit 1; }
.venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py" capture
.venv/bin/python -u "$DASK312_ROOT/scripts/preflight.py"
export VERSION=dask DATASET=sample N_REVIEWS=10000 CACHE=warm
export INPUT_PARQUET="$DASK312_ROOT/sample_parquet" REFERENCE_TABLE="$DASK_SAMPLE_REF"
export OUT="$DASK312_ROOT/preflight" TABLE_ROOT="$DASK312_ROOT/preflight_tables"
export EXTRA="--batch-rows 4096 --memory-limit 3072MiB"
export SLURM_ARRAY_TASK_ID=1
for WORKERS in 1 4; do
    export WORKERS
    bash jobs/run.sbatch
    .venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py"
done
touch "$DASK312_ROOT/PREFLIGHT_PASS"
.venv/bin/python "$DASK312_ROOT/scripts/submit_phase.py" 1 "$SLURM_JOB_ID"
