#!/bin/bash
# One allocation: sequential and Polars processes, separate from historical threaded runs.
# Default output: results/final/polars_processes; no historical results are moved.
# Submit from the repository root: sbatch jobs/polars_campaign.sbatch
#SBATCH --job-name=polars-campaign
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=64
#SBATCH --mem=128G
#SBATCH --time=24:00:00
#SBATCH --output=slurm-%x-%j.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"
OUT=${OUT:-results/final/polars_processes}
WORKER_LIST=${WORKER_LIST:-"1 2 4 8 16 32"}
REPETITIONS=${REPETITIONS:-5}
DATASET=${DATASET:-full}
if [ "$DATASET" != full ]; then
    echo "ERROR: this campaign is for full data; use submit_all.sh for profiles" >&2
    exit 1
fi
if [[ ! "$REPETITIONS" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: REPETITIONS must be a positive integer" >&2
    exit 1
fi
for workers in $WORKER_LIST; do
    if [[ ! "$workers" =~ ^[1-9][0-9]*$ ]] || (( 2 * workers > SLURM_CPUS_PER_TASK )); then
        echo "ERROR: worker count exceeds this job's CPU allocation: $workers" >&2
        exit 1
    fi
done
export OUT DATASET
export N_REVIEWS="" EXTRA=""  # profile the 100k sample in separate jobs
export POLARS_MAX_THREADS=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
mkdir -p "$OUT/slurm_logs"
git rev-parse HEAD > "$OUT/code_commit_job${SLURM_JOB_ID}.txt"
reference=${REFERENCE_TABLE:-}
for ((rep=1; rep<=REPETITIONS; rep++)); do
    # Shared runner uses this variable for the repetition, even in a non-array job.
    export SLURM_ARRAY_TASK_ID=$rep
    log="$OUT/slurm_logs/slurm-bench-${SLURM_JOB_ID}_${rep}.out"
    if [ -e "$log" ]; then
        echo "ERROR: refusing to overwrite $log" >&2
        exit 1
    fi
    echo "$(date -Is) sequential repetition=$rep" | tee -a "$log"
    VERSION=sequential WORKERS=1 REFERENCE_TABLE="$reference" \
        srun --exclusive --exact --ntasks=1 --cpus-per-task=2 --export=ALL \
        bash jobs/run.sbatch >> "$log" 2>&1
    if [ -z "$reference" ]; then
        reference="${TABLE_ROOT:-$HOME/scratch/yelp_tables}/job${SLURM_JOB_ID}/sequential_w1_rep1.csv"
    fi
    for workers in $WORKER_LIST; do
        echo "$(date -Is) polars_processes processes=$workers threads_per_process=1 repetition=$rep" | tee -a "$log"
        VERSION=polars_processes WORKERS="$workers" REFERENCE_TABLE="$reference" \
            srun --exclusive --exact --ntasks=1 --cpus-per-task=$((2 * workers)) --export=ALL \
            bash jobs/run.sbatch >> "$log" 2>&1
    done
done
echo "$(date -Is) campaign completed: reference=$reference"
