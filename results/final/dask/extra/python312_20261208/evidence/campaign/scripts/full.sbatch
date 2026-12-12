#!/bin/bash
set -euo pipefail
cd "$DASK312_CODE"
export WORKERS="${1:?worker count required}"
state="$DASK312_ROOT/state/w$WORKERS"
mkdir -p "$state"
[ ! -f "$state/FAILED" ] || { echo 'Earlier repetition failed: skipping further scoring.'; exit 1; }
trap 'rc=$?; echo "job=$SLURM_JOB_ID repetition=$SLURM_ARRAY_TASK_ID exit=$rc" > "$state/FAILED"; exit "$rc"' ERR
.venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py"
export VERSION=dask DATASET=full N_REVIEWS=6990280 CACHE=warm
export INPUT_PARQUET=/home/pc36/data/yelp/parquet_64 REFERENCE_TABLE="$DASK_FULL_REF"
export OUT="$DASK312_ROOT/w$WORKERS" TABLE_ROOT="$DASK312_ROOT/tables"
export EXTRA="--batch-rows 4096 --memory-limit 3072MiB"
bash jobs/run.sbatch
.venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py"
touch "$state/rep_${SLURM_ARRAY_TASK_ID}.done"
for rep in 1 2 3 4 5; do
    [ -f "$state/rep_${rep}.done" ] || exit 0
done
mkdir "$state/next_submission_lock"
case "$WORKERS" in
    1) next=2 ;; 2) next=4 ;; 4) next=8 ;; 8) next=16 ;; 16) next=32 ;; 32) next=profiles ;;
esac
.venv/bin/python "$DASK312_ROOT/scripts/submit_phase.py" "$next" "$SLURM_ARRAY_JOB_ID"
