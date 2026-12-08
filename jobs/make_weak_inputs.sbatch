#!/bin/bash
# Create the inputs of the weak-scaling experiment as a Slurm batch job (Members
# A and B). Submit from the repository root. For every worker count p, the job
# makes a random, seeded sample of p x N_PER_WORKER reviews of the full file, as
# JSON (sequential, processes) and as Parquet (Dask, Polars).
# It writes $DATA/weak_<N>.json and $DATA/weak_<N>_parquet/ (never in Git), and
# in $OUT the manifest inputs.csv and the conversion times conversion.csv.
# Example for a test (200 reviews per worker): sbatch jobs/make_weak_inputs.sbatch
# Example for the real inputs:
#   FULL=$HOME/data/yelp/yelp_academic_dataset_review.json DATA=$HOME/data/yelp/weak \
#     OUT=results/final/weak N_PER_WORKER=200000 sbatch jobs/make_weak_inputs.sbatch
#SBATCH --job-name=weak-inputs
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --cpus-per-task=2
#SBATCH --mem=8G
#SBATCH --time=01:00:00
#SBATCH --output=slurm-%x-%j.out

# Stop the job if a command fails, a variable is not set, or a pipeline fails.
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# The settings below are environment variables, so they can be changed in the
# sbatch command without editing this file. The defaults are for tests; give
# other values for the real inputs: FULL is the full file (6,990,280 reviews),
# DATA is $HOME/data/yelp/weak (about 10 GB of JSON and Parquet), OUT is
# results/final/weak, and N_PER_WORKER is 200000 reviews per worker.
FULL=${FULL:-$HOME/data/yelp/sample_10k.json}
DATA=${DATA:-$HOME/scratch/weak_test}
OUT=${OUT:-results_test/weak}
# The cluster already defines DATA=/data for every user, so give DATA yourself in the
# command, even for a test (for example DATA=$HOME/scratch/weak_test sbatch ...).
mkdir -p "$DATA" 2>/dev/null && [ -w "$DATA" ] || {
    echo "ERROR: cannot write in DATA=$DATA. Set DATA to a folder of yours in the command." >&2; exit 1; }
N_PER_WORKER=${N_PER_WORKER:-200}

# WORKER_LIST gives one problem size per worker count, and the same SEED gives
# the same samples. PARTS_PER_WORKER is the number of Parquet parts per worker
# (Member E gives the best value).
WORKER_LIST=${WORKER_LIST:-"1 2 4 8 16 32"}
SEED=${SEED:-42}
PARTS_PER_WORKER=${PARTS_PER_WORKER:-4}

# Record where and when the job ran, and with which settings.
echo "job=${SLURM_JOB_ID:-} node=$(hostname) date=$(date -Is) | load: $(cat /proc/loadavg)"
echo "full=$FULL data=$DATA out=$OUT n_per_worker=$N_PER_WORKER workers=$WORKER_LIST seed=$SEED parts_per_worker=$PARTS_PER_WORKER"

# WORKER_LIST is not quoted on purpose: every worker count is one argument.
# The last command prints the disk space that the inputs take.
.venv/bin/python -m src.make_weak_inputs \
    --full "$FULL" --data-dir "$DATA" --out "$OUT" \
    --workers $WORKER_LIST --n-per-worker "$N_PER_WORKER" \
    --seed "$SEED" --parts-per-worker "$PARTS_PER_WORKER"
du -sh "$DATA"
