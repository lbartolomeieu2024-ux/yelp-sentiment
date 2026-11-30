#!/bin/bash
# Process-pool version (Member D). Workers = --cpus-per-task, so they can never disagree.
# Submit from the repo folder; choose CPUs and repetitions on the command line:
#   sbatch --cpus-per-task=2 --array=1 jobs/old/processes.sbatch              # test on the 100k sample
#   INPUT=/home/pc36/data/yelp/yelp_academic_dataset_review.json OUT=results \
#     sbatch --cpus-per-task=8 --array=1-3%1 jobs/old/processes.sbatch        # full file, one rep at a time
#SBATCH --job-name=proc
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=03:00:00
#SBATCH --output=slurm-%x-%A_%a.out

source ~/yelp-venv/bin/activate
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# ---- settings: defaults are for TESTS; override with environment variables for the real runs ----
INPUT=${INPUT:-/home/pc36/data/yelp/sample_100k.json}
OUT=${OUT:-results_test}
BATCH=${BATCH:-67108864}                 # bytes per batch (64 MiB)
# -------------------------------------------------------------------------------------------------

WORKERS=$SLURM_CPUS_PER_TASK
REP=${SLURM_ARRAY_TASK_ID:-1}
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 POLARS_MAX_THREADS=1
mkdir -p "$OUT/profile" ~/scratch

echo "job=$SLURM_JOB_ID rep=$REP workers=$WORKERS batch=$BATCH node=$(hostname) cpus=$SLURM_CPUS_ON_NODE $(taskset -cp $$) | load: $(cat /proc/loadavg)"
/usr/bin/time -v python scripts/old/run_processes_pilot.py \
    --input "$INPUT" --workers "$WORKERS" --batch-size "$BATCH" --repetition "$REP" \
    --output ~/scratch/proc_table_w${WORKERS}_rep${REP}.csv \
    --results "$OUT/processes.csv" --extra "$OUT/processes_extra.csv" \
    2> "$OUT/profile/time_v_proc_w${WORKERS}_rep${REP}.txt"
echo "load after: $(cat /proc/loadavg)"
