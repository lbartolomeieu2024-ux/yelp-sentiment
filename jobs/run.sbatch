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

# ---- settings: full data by default; DATASET=sample selects the 10k test inputs, DATASET=profile the 100k profiling sample ----
: "${VERSION:?set VERSION (sequential, processes, dask, polars, polars_processes or template)}"
: "${WORKERS:?set WORKERS}"
DATASET=${DATASET:-full}
case "$DATASET" in
    full)
        DEFAULT_JSON="$HOME/data/yelp/yelp_academic_dataset_review.json"
        DEFAULT_PARQUET="$HOME/data/yelp/parquet_64"
        DEFAULT_OUT=results/final ;;
    sample)
        DEFAULT_JSON="$HOME/data/yelp/sample_10k.json"
        DEFAULT_PARQUET="$HOME/data/yelp/sample_10k_parquet"
        DEFAULT_OUT=results/final/sample ;;
    profile)
        DEFAULT_JSON="$HOME/data/yelp/sample_100k.json"
        DEFAULT_PARQUET="$HOME/data/yelp/sample_100k_parquet"
        DEFAULT_OUT=results/final/profile ;;
    *) echo "ERROR: DATASET must be full, sample or profile" >&2; exit 1 ;;
esac
INPUT_JSON=${INPUT_JSON:-$DEFAULT_JSON}
INPUT_PARQUET=${INPUT_PARQUET:-$DEFAULT_PARQUET}
OUT=${OUT:-$DEFAULT_OUT}
CACHE=${CACHE:-warm}                     # warm or cold, written to the results CSV
N_REVIEWS=${N_REVIEWS:-}                 # empty = all reviews
EXTRA=${EXTRA:-}                         # version-specific options, e.g. "--batch-size 67108864"
REFERENCE_TABLE=${REFERENCE_TABLE:-}     # sequential one-worker summary of the same reviews
TABLE_ROOT=${TABLE_ROOT:-$HOME/scratch/yelp_tables}
# -------------------------------------------------------------------------------------------------

REP=${SLURM_ARRAY_TASK_ID:-1}
case "$VERSION" in
    dask|polars|polars_processes) INPUT=$INPUT_PARQUET ;;
    *)           INPUT=$INPUT_JSON ;;
esac
if [ ! -f "$INPUT" ] && [ ! -d "$INPUT" ]; then
    echo "ERROR: $DATASET input not found: $INPUT" >&2
    echo "Sample Parquet must be converted from the same sample_10k.json; use INPUT_JSON/INPUT_PARQUET for custom paths." >&2
    exit 1
fi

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
NAME="${VERSION}_w${WORKERS}_rep${REP}"
TIMING_DIR="$OUT/timings/job$RUN_ID"
EXTRA_ARGS=()
read -r -a EXTRA_ARGS <<< "$EXTRA"
PROFILE_MODE=""
for ((i=0; i<${#EXTRA_ARGS[@]}; i++)); do
    case "${EXTRA_ARGS[$i]}" in
        --profile)
            PROFILE_MODE=python
            case "${EXTRA_ARGS[$((i+1))]:-}" in
                python|syscalls) PROFILE_MODE=${EXTRA_ARGS[$((i+1))]} ;;
            esac ;;
        --profile=*) PROFILE_MODE=${EXTRA_ARGS[$i]#--profile=} ;;
    esac
done
PROFILE_DIR="$OUT/profiles/$PROFILE_MODE/job$RUN_ID/$NAME"
PARGS=()
if [ -n "$PROFILE_MODE" ]; then
    case "$PROFILE_MODE" in
        python|syscalls) ;;
        *) echo "ERROR: --profile must be python or syscalls" >&2; exit 1 ;;
    esac
    mkdir -p "$(dirname "$PROFILE_DIR")"
    RESOURCE_REPORT="${PROFILE_DIR}_time_v.txt"
    PARGS=(--profile-dir "$PROFILE_DIR")
else
    mkdir -p "$TIMING_DIR"
    RESOURCE_REPORT="$TIMING_DIR/${NAME}_time_v.txt"
    if [ -e "$TIMING_DIR/$NAME.csv" ]; then
        echo "ERROR: timing file already exists: $TIMING_DIR/$NAME.csv" >&2
        exit 1
    fi
fi
mkdir -p "$TABLE_DIR"
echo "output=$TABLE_DIR/${VERSION}_w${WORKERS}_rep${REP}.csv reference=$REFERENCE_TABLE"
echo "dataset=$DATASET input=$INPUT n_reviews=${N_REVIEWS:-all} profile=${PROFILE_MODE:-off}"
if [ -n "$PROFILE_MODE" ]; then
    echo "profiles=$PROFILE_DIR"
else
    echo "timings=$TIMING_DIR/$NAME.csv"
fi
echo "job=$SLURM_JOB_ID version=$VERSION rep=$REP workers=$WORKERS cpus=$SLURM_CPUS_PER_TASK node=$(hostname) | load: $(cat /proc/loadavg)"
/usr/bin/time -v .venv/bin/python "scripts/run_${VERSION}.py" \
    --input "$INPUT" --workers "$WORKERS" ${NARGS[@]+"${NARGS[@]}"} \
    --repetition "$REP" --cache "$CACHE" \
    ${RARGS[@]+"${RARGS[@]}"} \
    --output "$TABLE_DIR/${VERSION}_w${WORKERS}_rep${REP}.csv" \
    --results "$TIMING_DIR/$NAME.csv" ${PARGS[@]+"${PARGS[@]}"} ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"} \
    2> "$RESOURCE_REPORT"
echo "load after: $(cat /proc/loadavg)"
