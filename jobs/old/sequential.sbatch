#!/bin/bash
# Full sequential baseline (Member C): every speedup is computed against these runs.
# One repetition per array task. Submit from the repo folder:
#   sbatch --array=1   jobs/old/sequential.sbatch    # first 1 run: check it takes >= 10 min and fits in 4 GB
#   sbatch --array=2-5 jobs/old/sequential.sbatch    # then the other 4 repetitions
#SBATCH --job-name=seq-full
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --cpus-per-task=1
#SBATCH --mem=8G
#SBATCH --time=03:00:00
#SBATCH --output=slurm-%x-%A_%a.out

source ~/yelp-venv/bin/activate
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# ---- settings: change these 2 lines when B gives you the real data ----
INPUT=/home/pc36/data/yelp/yelp_academic_dataset_review.json   # full dataset, 6,990,280 reviews (B)
OUT=results                                                    # results/sequential.csv + results/profile/                 # TEST folder; real run: results
# ------------------------------------------------------------------------

export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
REP=${SLURM_ARRAY_TASK_ID:-1}          # array task number = repetition number
TABLE_ROOT=${TABLE_ROOT:-$HOME/scratch/yelp_tables}
RUN_ID=${SLURM_ARRAY_JOB_ID:-$SLURM_JOB_ID}
TABLE_DIR="$TABLE_ROOT/job$RUN_ID"
mkdir -p "$OUT/profile" "$TABLE_DIR"

echo "job=$SLURM_JOB_ID rep=$REP node=$(hostname) cpus=$SLURM_CPUS_ON_NODE $(taskset -cp $$) | load: $(cat /proc/loadavg)"
/usr/bin/time -v python scripts/run_sequential.py \
    --input "$INPUT" --repetition "$REP" \
    --output "$TABLE_DIR/sequential_w1_rep${REP}.csv" \
    --results "$OUT/sequential.csv" \
    2> "$OUT/profile/time_v_full_job${RUN_ID}_rep${REP}.txt"
echo "load after: $(cat /proc/loadavg)"
