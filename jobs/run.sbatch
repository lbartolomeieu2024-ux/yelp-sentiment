#!/bin/bash
# Shared job for ALL versions: one run = one version, one worker count, one repetition.
# Do not submit it directly; use jobs/submit_all.sh, which sets --cpus-per-task (2 x workers,
# because a Slurm CPU is a hardware thread), --mem, --array (repetitions) and the variables below.
#SBATCH --job-name=bench
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --time=03:00:00
#SBATCH --output=slurm-%x-%A_%a.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# ---- settings: defaults are for TESTS; override with environment variables for the real runs ----
: "${VERSION:?set VERSION (sequential, processes, dask, polars or template)}"
: "${WORKERS:?set WORKERS}"
INPUT_JSON=${INPUT_JSON:-$HOME/data/yelp/sample_10k.json}
INPUT_PARQUET=${INPUT_PARQUET:-$HOME/data/yelp/parquet_64}
OUT=${OUT:-results_test}                 # real runs: OUT=results/final
CACHE=${CACHE:-warm}                     # warm or cold, written to the results CSV
N_REVIEWS=${N_REVIEWS:-}                 # empty = all reviews
EXTRA=${EXTRA:-}                         # version-specific options, e.g. "--batch-size 67108864"
REFERENCE_TABLE=${REFERENCE_TABLE:-}     # sequential one-worker summary of the same reviews
TABLE_ROOT=${TABLE_ROOT:-$HOME/scratch/yelp_tables}
# -------------------------------------------------------------------------------------------------

REP=${SLURM_ARRAY_TASK_ID:-1}
case "$VERSION" in
    dask|polars) INPUT=$INPUT_PARQUET ;;
    *)           INPUT=$INPUT_JSON ;;
esac

NARGS=()
if [ -n "$N_REVIEWS" ]; then NARGS=(--n-reviews "$N_REVIEWS"); fi
RARGS=()
if [ -n "$REFERENCE_TABLE" ]; then
    RARGS=(--reference "$REFERENCE_TABLE")
elif [ "$VERSION" != sequential ]; then
    echo "ERROR: set REFERENCE_TABLE to the matching sequential one-worker table" >&2
    exit 1
fi

RUN_ID=${SLURM_ARRAY_JOB_ID:-$SLURM_JOB_ID}
TABLE_DIR="$TABLE_ROOT/job$RUN_ID"
mkdir -p "$OUT/profile" "$TABLE_DIR"
echo "output=$TABLE_DIR/${VERSION}_w${WORKERS}_rep${REP}.csv reference=$REFERENCE_TABLE"
echo "job=$SLURM_JOB_ID version=$VERSION rep=$REP workers=$WORKERS cpus=$SLURM_CPUS_PER_TASK node=$(hostname) | load: $(cat /proc/loadavg)"
/usr/bin/time -v .venv/bin/python "scripts/run_${VERSION}.py" \
    --input "$INPUT" --workers "$WORKERS" ${NARGS[@]+"${NARGS[@]}"} \
    --repetition "$REP" --cache "$CACHE" \
    ${RARGS[@]+"${RARGS[@]}"} \
    --output "$TABLE_DIR/${VERSION}_w${WORKERS}_rep${REP}.csv" \
    --results "$OUT/runs.csv" $EXTRA \
    2> "$OUT/profile/time_v_${VERSION}_w${WORKERS}_job${RUN_ID}_rep${REP}.txt"
echo "load after: $(cat /proc/loadavg)"
