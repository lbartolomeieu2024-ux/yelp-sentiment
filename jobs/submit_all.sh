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
#   DATASET=profile             Use the 100k profiling sample (see docs/profiling.md).
#   VERSIONS=polars             Run the original threaded Polars version.
#   VERSIONS=polars_processes   Run Polars with spawned process workers (one thread each).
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
    full|sample|profile) ;;
    *) echo "ERROR: DATASET must be full, sample or profile" >&2; exit 1 ;;
esac
GB_PER_WORKER=${GB_PER_WORKER:-4}        # same memory rule for every version

# Queue limit: one user may have MAX_QUEUED jobs in the queue (every repetition of an
# array counts, and so does an interactive Jupyter session). Slurm rejects a submission
# above that. This script therefore submits an array only when it fits, and waits
# otherwise (WAIT=1, the default; POLL seconds between two looks at the queue). With
# WAIT=0 it stops at the first array that does not fit and says which one.
# Keep the terminal open (or start it with: nohup bash jobs/submit_all.sh > submit.log 2>&1 &)
# until everything is submitted. If you stop it, run again only what is missing, for
# example VERSIONS=polars WORKER_LIST="8 16 32".
MAX_QUEUED=${MAX_QUEUED:-8}
WAIT=${WAIT:-1}
POLL=${POLL:-60}

# Number of jobs of one array: "1-5" gives 5, "3" gives 1, "1,3,5" gives 3.
n_reps=0
IFS=, read -ra pieces <<< "${REPS%%\%*}"
for piece in "${pieces[@]}"; do
    if [[ $piece == *-* ]]; then n_reps=$((n_reps + ${piece#*-} - ${piece%-*} + 1)); else n_reps=$((n_reps + 1)); fi
done

# Number of jobs this user has in the queue (-r prints one line per array task).
queued() {
    local lines
    lines=$(squeue -u "${USER:-$(id -un)}" -h -r -o %i) || { echo "ERROR: squeue failed: is this the cluster?" >&2; return 1; }
    if [ -z "$lines" ]; then echo 0; else wc -l <<< "$lines"; fi
}

for v in $VERSIONS; do
    for w in $WORKER_LIST; do
        mem=$((w * GB_PER_WORKER))
        if [ "$mem" -lt 8 ]; then mem=8; fi
        while true; do
            in_queue=$(queued) || exit 1
            if [ $((in_queue + n_reps)) -le "$MAX_QUEUED" ]; then break; fi
            if [ "$WAIT" != 1 ]; then
                echo "queue full ($in_queue of $MAX_QUEUED jobs, $n_reps more do not fit): stopped before $v with $w workers." >&2
                echo "Everything before it was submitted. Run the rest later, starting with VERSIONS=\"$v\" WORKER_LIST=\"$w\"." >&2
                exit 1
            fi
            echo "queue full ($in_queue of $MAX_QUEUED jobs): waiting to submit $v with $w workers"
            sleep "$POLL"
        done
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
