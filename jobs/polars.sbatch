#!/bin/bash
# Run the Polars pipeline as a Slurm batch job. Submit from the repository root.
# INPUT must name a Parquet file or folder accessible from the compute node.
# Start with one small run; use --array=1-5%1 for five repetitions, one at a time.
# Example: INPUT=/path/to/sample_10k_parquet sbatch jobs/polars.sbatch
#SBATCH --job-name=polars
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=16G
#SBATCH --time=03:00:00
#SBATCH --array=1
#SBATCH --output=slurm-%x-%A_%a.out

# Stop if a command fails, a required variable is missing, or a pipeline fails.
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# Settings can be supplied before sbatch without editing this file. Use a
# Linux environment installed on the cluster, not the local WSL environment.
VENV=${VENV:-$HOME/yelp-venv}
: "${INPUT:?Set INPUT to the cluster Parquet file or folder before submitting}"
: "${REFERENCE_TABLE:?Set REFERENCE_TABLE to the matching sequential one-worker summary}"
OUT=${OUT:-results}
SCORING=${SCORING:-map_elements}
N_REVIEWS=${N_REVIEWS:-10000}          # use all for the full dataset
TABLE_DIR=${TABLE_DIR:-$HOME/scratch/yelp_tables/job${SLURM_ARRAY_JOB_ID:-$SLURM_JOB_ID}}
source "$VENV/bin/activate"

# Match the Polars thread limit to the CPUs requested from Slurm. Limit other
# numerical libraries to one thread so they do not create extra thread pools.
WORKERS=$SLURM_CPUS_PER_TASK
REP=$SLURM_ARRAY_TASK_ID
export POLARS_MAX_THREADS="$WORKERS"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1

# Job IDs keep output files distinct even if the same experiment is submitted
# again. Large analytical tables stay outside Git; small timings go in results/.
RUN="${SCORING}_w${WORKERS}_${SLURM_ARRAY_JOB_ID}_${REP}"
mkdir -p "$OUT/profile" "$TABLE_DIR"

echo "job=$SLURM_JOB_ID node=$(hostname) date=$(date -Is)"
echo "workers=$WORKERS repetition=$REP scoring=$SCORING n_reviews=$N_REVIEWS"
echo "input=$INPUT environment=$VENV"
echo "POLARS_MAX_THREADS=$POLARS_MAX_THREADS OMP_NUM_THREADS=$OMP_NUM_THREADS OPENBLAS_NUM_THREADS=$OPENBLAS_NUM_THREADS MKL_NUM_THREADS=$MKL_NUM_THREADS"
echo "CPU affinity: $(taskset -cp $$) | load before: $(cat /proc/loadavg)"
python --version
python -c "import polars; from importlib.metadata import version; print('polars:', polars.__version__, 'VADER:', version('vaderSentiment'))"

# A Bash array keeps paths containing spaces as single command arguments.
ARGS=(
    --input "$INPUT"
    --workers "$WORKERS"
    --scoring "$SCORING"
    --repetition "$REP"
    --output "$TABLE_DIR/polars_w${WORKERS}_rep${REP}.csv"
    --results "$OUT/polars.csv"
    --reference "$REFERENCE_TABLE"
)
if [[ "$N_REVIEWS" != "all" ]]; then
    ARGS+=(--n-reviews "$N_REVIEWS")
fi

# This is a normal timing run, without cProfile overhead. time -v also records
# CPU time and peak memory. Its elapsed time includes Python startup, whereas
# the pipeline's own total starts after imports and argument parsing.
/usr/bin/time -v python scripts/run_polars.py "${ARGS[@]}" \
    2> "$OUT/profile/time_v_${RUN}.txt"
echo "load after: $(cat /proc/loadavg)"
