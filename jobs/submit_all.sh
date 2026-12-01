#!/bin/bash
# Submit every version at every worker count, so each version gets the same number of jobs.
# Run from the repo folder. Examples:
#   bash jobs/baseline_sequential.sh   # full-data reference
#   DATASET=sample REFERENCE_TABLE=/path/to/sample_reference.csv bash jobs/submit_all.sh
# --dependency=singleton makes jobs run one at a time: clean timings, and a 32-worker job
# (64 CPUs) never exceeds the group limit.


# ============================================================================
# HOW TO USE THIS FILE
# ============================================================================
# Run commands in a terminal on the cluster, from the repository folder.
# The examples below are comments: remove the leading "# " when copying them.
#
# The main settings:
#
#   DATASET=sample              Use the prepared 10k sample. Default: full dataset.
#   VERSIONS=polars             Run only Polars. Other choices: dask, processes, sequential.
#   WORKER_LIST=2               Use two workers (two threads for Polars).
#   REPS=1-5                    Run five times. REPS=1 runs just once.
#   EXTRA="--profile python"    Profile Python calls per stage; no benchmark timings.
#   EXTRA="--profile syscalls"  Profile system calls per stage instead (requires strace).
#
# First complete the setup below. Then choose the version you want to run.

# ----------------------------------------------------------------------------
# STEP 1: Choose full data or the sample
# ----------------------------------------------------------------------------
# Full data is the default. It uses all reviews, with timings in results/final/.
# No input or output paths need setting if the files are in the locations below.
#
#   export DATASET=full
#
# For a smaller trial, choose the prepared 10,000-review sample instead:
#
#   export DATASET=sample
#
# Full inputs:
#   JSON:     ~/data/yelp/yelp_academic_dataset_review.json
#   Parquet:  ~/data/yelp/parquet_64/
#
# Sample inputs:
#   JSON:     ~/data/yelp/sample_10k.json
#   Parquet:  ~/data/yelp/sample_10k_parquet/
#
# Dask/Polars use the selected Parquet; sequential/processes use its matching JSON.
# The sample Parquet must already exist and be converted from sample_10k.json.
# Sample timings go to results/final/sample/ so they do not mix with full runs.
#
# If you previously exported custom paths or a review limit, clear them to use
# the selected defaults (these commands only clear settings, not files):
#
#   unset INPUT_JSON INPUT_PARQUET N_REVIEWS OUT
#   export EXTRA=""
#
# For files elsewhere, INPUT_JSON and INPUT_PARQUET can still override the paths.
# N_REVIEWS is an optional prefix limit; leave it unset to process the whole file.

# ----------------------------------------------------------------------------
# STEP 2: Create the sequential reference BEFORE running a parallel version
# ----------------------------------------------------------------------------
# Run the sequential version once, with one worker:
#
#   bash jobs/baseline_sequential.sh
#
# WAIT for the job to finish. Open its Slurm log and find the "output=" path.
# Save that actual path below; every candidate will compare its output with it:
#
#   export REFERENCE_TABLE="/actual/path/from/the/log/sequential_w1_rep1.csv"
#
# If you change the input or the number of reviews, create a matching reference
# again. A sample reference cannot validate a full-dataset run.

# ----------------------------------------------------------------------------
# RUN ALL PARALLEL VERSIONS / FIND YOUR OUTPUTS
# ----------------------------------------------------------------------------
# After completing steps 1 and 2, this runs Processes, Dask and Polars at
# 2, 4, 8, 16 and 32 workers, with five repetitions per configuration:
#
#   bash jobs/submit_all.sh
#
# To choose several worker counts yourself, use WORKER_LIST="1 2 4".
# To switch datasets, set DATASET=full or DATASET=sample and create its reference.
# You can also put DATASET=sample directly before any command below.
# OUT defaults to results/final (full) or results/final/sample (sample).
#
# Timings:       $OUT/timings/job<id>/<version>_w<workers>_rep<rep>.csv
# Summary table: the "output=" path printed in each Slurm log
# Python calls: $OUT/profiles/python/job<id>/<version>_w<workers>_rep<rep>/*.prof
# Syscalls:     $OUT/profiles/syscalls/job<id>/<version>_w<workers>_rep<rep>/*.csv
#
# Choose ONE command from the examples below, then paste it into the terminal.
# Each example is a complete command; the trailing backslash continues it onto
# the next line. Do not run every example unless you want every listed job.
#
# Python mode: function calls per stage, saved as .prof files.
# Syscall mode: system-call counts/errors/durations per stage, saved as .csv files.
# Both modes include available worker read/score stages. Syscall tracing also
# follows native threads. Warm-up and validation are outside the stage reports.
# Profiling still checks output correctness and does NOT add benchmark timings.
#
# Syscalls require strace on the execution node and permission to trace there.
# Start with DATASET=sample and its matching REFERENCE_TABLE: tracing is slower.
# The examples use the DATASET chosen in step 1; they do not switch it for you.
# See docs/profiling.md for stage attribution and how to interpret the reports.
#
# Profiling OFF: set EXTRA="" explicitly, clearing any previously exported mode.


VERSIONS=${VERSIONS:-"processes dask polars"}
WORKER_LIST=${WORKER_LIST:-"2 4 8 16 32"}
REPS=${REPS:-1-5}
DATASET=${DATASET:-full}
case "$DATASET" in
    full|sample) ;;
    *) echo "ERROR: DATASET must be full or sample" >&2; exit 1 ;;
esac
GB_PER_WORKER=${GB_PER_WORKER:-4}        # same memory rule for every version
for v in $VERSIONS; do
    for w in $WORKER_LIST; do
        mem=$((w * GB_PER_WORKER))
        if [ "$mem" -lt 8 ]; then mem=8; fi
        sbatch --cpus-per-task=$((2 * w)) --mem=${mem}G --array="$REPS" \
               --dependency=singleton \
               --export=ALL,VERSION="$v",WORKERS="$w",DATASET="$DATASET" jobs/run.sbatch
    done
done


# ----------------------------------------------------------------------------
# SEQUENTIAL: additional measurements or profiling against the saved reference
# ----------------------------------------------------------------------------
# Normal: one worker, five repetitions.
#
#   VERSIONS=sequential WORKER_LIST=1 REPS=1-5 \
#   EXTRA="" bash jobs/submit_all.sh
#
# Python-call profiling: one worker, one repetition.
#
#   VERSIONS=sequential WORKER_LIST=1 REPS=1 \
#   EXTRA="--profile python" bash jobs/submit_all.sh
#
# System-call profiling: one worker, one repetition.
#
#   VERSIONS=sequential WORKER_LIST=1 REPS=1 \
#   EXTRA="--profile syscalls" bash jobs/submit_all.sh


# ----------------------------------------------------------------------------
# PROCESS POOL: choose a normal run OR a profiling run
# ----------------------------------------------------------------------------
# Normal: two workers, five repetitions.
#
#   VERSIONS=processes WORKER_LIST=2 REPS=1-5 \
#   EXTRA="" bash jobs/submit_all.sh
#
# Python-call profiling: two workers, one repetition.
#
#   VERSIONS=processes WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile python" bash jobs/submit_all.sh
#
# System-call profiling: two workers, one repetition.
#
#   VERSIONS=processes WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile syscalls" bash jobs/submit_all.sh


# ----------------------------------------------------------------------------
# DASK: choose a normal run OR a profiling run
# ----------------------------------------------------------------------------
# Normal: two workers, five repetitions. Saves benchmark timing rows.
#
#   VERSIONS=dask WORKER_LIST=2 REPS=1-5 \
#   EXTRA="" bash jobs/submit_all.sh
#
# Python-call profiling: two workers, one repetition. Saves profiles, not benchmark timing rows.
#
#   VERSIONS=dask WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile python" bash jobs/submit_all.sh
#
# System-call profiling: two workers, one repetition.
#
#   VERSIONS=dask WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile syscalls" bash jobs/submit_all.sh


# ----------------------------------------------------------------------------
# POLARS: choose a normal run OR a profiling run
# ----------------------------------------------------------------------------
# Normal: two threads, five repetitions. Scoring always uses map_elements.
#
#   VERSIONS=polars WORKER_LIST=2 REPS=1-5 \
#   EXTRA="" bash jobs/submit_all.sh
#
# Python-call profiling: two threads, one repetition.
#
#   VERSIONS=polars WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile python" bash jobs/submit_all.sh
#
# System-call profiling: two threads, one repetition.
#
#   VERSIONS=polars WORKER_LIST=2 REPS=1 \
#   EXTRA="--profile syscalls" bash jobs/submit_all.sh

# ----------------------------------------------------------------------------
# COMPARE COMPLETED RUNS (run after all repetitions have finished)
# ----------------------------------------------------------------------------
# Full-data comparison: median, minimum, maximum and sequential speedup.
#   .venv/bin/python scripts/analysis/strong_scaling_comparison.py
#
# Sample comparison:
#   .venv/bin/python scripts/analysis/strong_scaling_comparison.py --dir results/final/sample
#
# Summaries go to $OUT/summaries/. The latest job per configuration is selected;
# incomplete groups are flagged. Use --runs to select specific historical job
# folders instead; duplicate repetition numbers within that selection are rejected.
# A reference-creation run alone is not five sequential timing measurements.
