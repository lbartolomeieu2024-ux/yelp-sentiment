#!/bin/bash
# How large must a profiling sample be? Reads the full review file once, times
# VADER on a random subset to estimate the cost of each review, and reports the
# sample size that gives a chosen error, plus a check of the samples we use.
# Submit from the repository root. It writes representativeness.txt and
# sample_size_table.csv in $OUT. Example:
#   sbatch jobs/sample_size.sbatch
#   SAMPLES="$HOME/data/yelp/sample_10k.json $HOME/data/yelp/sample_100k.json" sbatch jobs/sample_size.sbatch
#SBATCH --job-name=sample-size
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --cpus-per-task=2
#SBATCH --mem=8G
#SBATCH --time=01:00:00
#SBATCH --output=slurm-%x-%j.out

# Stop the job if a command fails, a variable is not set, or a pipeline fails.
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

FULL=${FULL:-$HOME/data/yelp/yelp_academic_dataset_review.json}
SAMPLES=${SAMPLES:-$HOME/data/yelp/sample_10k.json}
OUT=${OUT:-results/sample_size}

# SAMPLES is a list separated by spaces, so it is not quoted on purpose.
.venv/bin/python scripts/analysis/sample_representativeness.py \
    --input "$FULL" --sample $SAMPLES --out-dir "$OUT"
