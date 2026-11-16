#!/bin/bash
# Submit from the repository root. INPUT is a converted Parquet file or directory.
# BLOCKSIZE changes the target partition size. WORKER_MEMORY overrides the per-worker cap.
# Use --array=1-5%1 to run five repetitions without overlapping.
#SBATCH --job-name=dask
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=03:00:00
#SBATCH --array=1
#SBATCH --output=slurm-%x-%A_%a.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

: "${INPUT:?Set INPUT to a Parquet file or directory on the cluster}"
VENV=${VENV:-$HOME/yelp-venv}
OUT=${OUT:-results}
TABLE_DIR=${TABLE_DIR:-$HOME/scratch/dask}
BLOCKSIZE=${BLOCKSIZE:-128MiB}
N_REVIEWS=${N_REVIEWS:-all}
WORKERS=$SLURM_CPUS_PER_TASK
REP=${SLURM_ARRAY_TASK_ID:-1}
RUN="w${WORKERS}_${SLURM_JOB_ID}_rep${REP}"

# Slurm reports the node memory request in MiB. Leave 25% for the
# scheduler, driver, worker supervisors and other untallied memory.
WORKER_MEMORY=${WORKER_MEMORY:-$((SLURM_MEM_PER_NODE * 3 / 4 / WORKERS))MiB}
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export ARROW_IO_THREADS=1
source "$VENV/bin/activate"

mkdir -p "$OUT/profile" "$TABLE_DIR"
SPILL=$(mktemp -d "${SLURM_TMPDIR:-${TMPDIR:-/tmp}}/dask-${SLURM_JOB_ID}-XXXXXXXX")
trap 'rm -rf -- "$SPILL"' EXIT

echo "job=$SLURM_JOB_ID node=$(hostname) date=$(date -Is)"
echo "input=$INPUT n_reviews=$N_REVIEWS workers=$WORKERS repetition=$REP blocksize=$BLOCKSIZE worker_memory=$WORKER_MEMORY"
echo "CPU affinity: $(taskset -cp $$) | load before: $(cat /proc/loadavg)"
python --version
python -c 'from importlib.metadata import version; print({name: version(name) for name in ("dask", "distributed", "pyarrow", "vaderSentiment")})'

ARGS=(
    --input "$INPUT" --workers "$WORKERS" --repetition "$REP"
    --blocksize "$BLOCKSIZE" --memory-limit "$WORKER_MEMORY" --local-directory "$SPILL"
    --output "$TABLE_DIR/table_${RUN}.csv" --results "$OUT/dask.csv"
)
if [[ "$N_REVIEWS" != all ]]; then
    ARGS+=(--n-reviews "$N_REVIEWS")
fi

/usr/bin/time -v -o "$OUT/profile/time_v_${RUN}.txt" \
    python -u scripts/run_dask.py "${ARGS[@]}"
echo "load after: $(cat /proc/loadavg)"
