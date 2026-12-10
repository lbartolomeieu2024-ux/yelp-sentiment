#!/bin/bash
# Submit the weak-scaling experiment (Members A and B). Run from the repository
# root. The problem grows with the workers: N_PER_WORKER reviews per worker.
# For every worker count p, this script submits every version through the
# shared job (jobs/submit_all.sh, which submits jobs/run.sbatch) on the sample
# of p x N_PER_WORKER reviews made by jobs/make_weak_inputs.sbatch. The parallel
# versions run with p workers, and the sequential version runs with 1 worker on
# the same sample (what one worker needs for the p times bigger problem).
# There is one folder per problem size, $OUT_ROOT/n<reviews>/timings/job<id>/, so the
# files of different sizes never overwrite each other.
#
# Every repetition is one job, and the queue takes MAX_QUEUED jobs of a user at
# a time. The script therefore submits what fits, writes it down in
# $OUT_ROOT/submitted.csv, and stops. Run it again later: it skips what is in
# submitted.csv and goes on with the rest. WAIT=1 keeps it waiting for room
# instead.
# Every parallel run is validated, so REFERENCE_DIR must hold sequential_n<reviews>.csv
# for every size (docs/weak_scaling.md, section 2, shows how to make them). Give DATA in
# the command, even for a test: the cluster defines DATA=/data for every user.
# Example that only prints what it would submit:
#   DRY_RUN=1 DATA=$HOME/scratch/weak_test REFERENCE_DIR=$HOME/scratch/weak_test_refs_tables bash jobs/submit_weak.sh
# Example for a test, after making the test inputs and their references:
#   DATA=$HOME/scratch/weak_test REFERENCE_DIR=$HOME/scratch/weak_test_refs_tables \
#     VERSIONS=template WORKER_LIST="1 2" REPS=1 bash jobs/submit_weak.sh
# Example for the real runs. results/final/weak holds the saved experiment, and its
# submitted.csv makes this script skip the 24 saved configurations, so a new run of
# the experiment goes to another OUT_ROOT:
#   DATA=$HOME/data/yelp/weak OUT_ROOT=results_test/weak_repro N_PER_WORKER=200000 \
#     REFERENCE_DIR=$HOME/scratch/weak_refs_tables bash jobs/submit_weak.sh
# The best configuration of a version (from its owner) goes in EXTRA_<version>:
#   EXTRA_processes="--batch-size 67108864" VERSIONS=processes bash jobs/submit_weak.sh

# Stop the script if a command fails, a variable is not set, or a pipeline fails.
set -euo pipefail

# The settings below are environment variables, so they can be changed in the
# command without editing this file. The defaults are for tests; give other
# values for the real runs: N_PER_WORKER is 200000 reviews per worker, DATA is
# $HOME/data/yelp/weak (made by make_weak_inputs.sbatch), and OUT_ROOT is
# results/final/weak for the saved experiment, or a new folder to run it again.
VERSIONS=${VERSIONS:-"sequential processes dask polars"}
WORKER_LIST=${WORKER_LIST:-"1 2 4 8 16 32"}
REPS=${REPS:-1-5}
N_PER_WORKER=${N_PER_WORKER:-200}
DATA=${DATA:-$HOME/scratch/weak_test}
OUT_ROOT=${OUT_ROOT:-results_test/weak}
REFERENCE_DIR=${REFERENCE_DIR:-}         # contains sequential_n<reviews>.csv for each size

# MAX_QUEUED is the number of jobs one user may have in the queue (project
# brief, section 4). WAIT=1 waits for room in the queue instead of stopping,
# and POLL is the number of seconds between two looks at the queue. FORCE=1
# submits again what is already in submitted.csv. DRY_RUN=1 prints the plan and
# submits nothing.
MAX_QUEUED=${MAX_QUEUED:-8}
WAIT=${WAIT:-0}
POLL=${POLL:-60}
FORCE=${FORCE:-0}
DRY_RUN=${DRY_RUN:-0}

# The paths below are relative, so the script must start in the repository root.
[ -f jobs/submit_all.sh ] || { echo "ERROR: run this script from the repo folder" >&2; exit 1; }
log="$OUT_ROOT/submitted.csv"

# Count the jobs in one array: "1-5" gives 5, "1-5%1" gives 5, "3" gives 1, and
# "1,3,5" gives 3.
n_reps=0
IFS=, read -ra pieces <<< "${REPS%%\%*}"
for piece in "${pieces[@]}"; do
    if [[ $piece == *-* ]]; then n_reps=$((n_reps + ${piece#*-} - ${piece%-*} + 1)); else n_reps=$((n_reps + 1)); fi
done

# Count the jobs this user has in the queue (-r prints one line per array
# task). If squeue fails the script stops, because without the count it could
# submit more than the queue takes.
queued() {
    local jobs
    jobs=$(squeue -u "${USER:-$(id -un)}" -h -r -o %i) || { echo "ERROR: squeue failed: is this the cluster?" >&2; return 1; }
    if [ -z "$jobs" ]; then echo 0; else wc -l <<< "$jobs"; fi
}

# Create the log of submitted configurations, with its header, on the first run.
if [ "$DRY_RUN" != 1 ]; then
    mkdir -p "$OUT_ROOT"
    [ -f "$log" ] || echo "version,workers,n_reviews,reps,job_id,date" > "$log"
fi

submitted=0; skipped=0; left=0; full=0
for p in $WORKER_LIST; do
    n=$((p * N_PER_WORKER))
    json="$DATA/weak_${n}.json"
    parquet="$DATA/weak_${n}_parquet"
    for v in $VERSIONS; do
        # The sequential version uses one worker on the p times bigger problem.
        w=$p
        if [ "$v" = sequential ]; then w=1; fi

        # Skip a configuration that is already in the log, unless FORCE=1. Once
        # the queue is full, only count the configurations that are left.
        if [ "$FORCE" != 1 ] && [ -f "$log" ] && grep -q "^$v,$w,$n," "$log"; then
            echo "skip       $v workers=$w reviews=$n (already in $log)"
            skipped=$((skipped + 1)); continue
        fi
        if [ "$full" = 1 ]; then left=$((left + 1)); continue; fi

        reference=""
        if [ -n "$REFERENCE_DIR" ]; then reference="$REFERENCE_DIR/sequential_n${n}.csv"; fi
        if [ "$v" != sequential ] && { [ -z "$reference" ] || [ ! -f "$reference" ]; }; then
            echo "ERROR: set REFERENCE_DIR with sequential_n${n}.csv before submitting $v" >&2
            exit 1
        fi
        if [ "$v" = sequential ] && [ ! -f "$reference" ]; then reference=""; fi

        # The version and its input must exist before a job waits hours in the
        # queue for nothing. Dask and Polars read the Parquet folder, which
        # needs at least one part per worker; the other versions read the JSON.
        [ -f "scripts/run_${v}.py" ] || { echo "ERROR: scripts/run_${v}.py not found" >&2; exit 1; }
        case "$v" in
            dask|polars)
                [ -d "$parquet" ] || { echo "ERROR: $parquet not found; run jobs/make_weak_inputs.sbatch" >&2; exit 1; }
                n_parts=$(find "$parquet" -name 'part-*.parquet' | wc -l)
                if [ "$n_parts" -lt "$w" ]; then
                    echo "ERROR: $parquet has $n_parts parts, $w workers need at least $w; run jobs/make_weak_inputs.sbatch with a larger PARTS_PER_WORKER" >&2; exit 1
                fi ;;
            *)
                [ -f "$json" ] || { echo "ERROR: $json not found; run jobs/make_weak_inputs.sbatch" >&2; exit 1; } ;;
        esac

        # Read the extra options of this version from EXTRA_<version>, if set.
        # The name of the version must be valid as part of a variable name.
        extra=""
        if [[ $v =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then extra_var="EXTRA_$v"; extra="${!extra_var:-}"; fi
        if [ "$DRY_RUN" = 1 ]; then
            echo "would submit $v workers=$w reviews=$n reps=$REPS out=$OUT_ROOT/n$n extra='$extra'"
            submitted=$((submitted + 1)); continue
        fi

        # Check that the queue has room for the n_reps jobs of this array.
        while true; do
            in_queue=$(queued) || exit 1
            if [ $((in_queue + n_reps)) -le "$MAX_QUEUED" ]; then break; fi
            if [ "$WAIT" != 1 ]; then full=1; break; fi
            sleep "$POLL"
        done
        if [ "$full" = 1 ]; then left=$((left + 1)); continue; fi

        # The shared job does the rest: 2 x workers CPUs, the same memory rule,
        # and one job per repetition. N_REVIEWS stays empty, because the sample
        # has exactly the reviews of this problem size.
        out=$(OUT="$OUT_ROOT/n$n" INPUT_JSON="$json" INPUT_PARQUET="$parquet" N_REVIEWS="" EXTRA="$extra" REFERENCE_TABLE="$reference" \
              VERSIONS="$v" WORKER_LIST="$w" REPS="$REPS" bash jobs/submit_all.sh 2>&1) || true
        job=$(sed -n 's/^Submitted batch job \([0-9][0-9]*\).*/\1/p' <<< "$out" | head -n 1)
        if [ -z "$job" ]; then
            echo "ERROR: Slurm did not accept $v workers=$w reviews=$n:" >&2; echo "$out" >&2; exit 1
        fi

        # Write the accepted job down, so the next run of this script skips it.
        echo "$v,$w,$n,$REPS,$job,$(date -Is)" >> "$log"
        echo "submitted  $v workers=$w reviews=$n reps=$REPS -> job $job"
        submitted=$((submitted + 1))
    done
done

# Report what was submitted now, what was submitted earlier, and what is left.
if [ "$DRY_RUN" = 1 ]; then
    echo "dry run: $submitted configurations ($n_reps jobs each) would be submitted, $skipped already in $log"
elif [ "$left" -gt 0 ]; then
    echo "queue full ($in_queue of $MAX_QUEUED jobs, $n_reps more do not fit): submitted $submitted now, $skipped earlier, $left left."
    echo "Run the same command again when jobs have finished (squeue -u \$USER), or add WAIT=1."
else
    echo "all configurations are submitted ($submitted now, $skipped earlier). Results: $OUT_ROOT/n*/timings/job*/*.csv"
fi
