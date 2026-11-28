#!/bin/bash
# Submit every version at every worker count, so each version gets the same number of jobs.
# Run from the repo folder. Examples:
#   VERSIONS=template WORKER_LIST=1 REPS=1 N_REVIEWS=2000 bash jobs/submit_all.sh   # test
#   OUT=results/final INPUT_JSON=$HOME/data/yelp/yelp_academic_dataset_review.json bash jobs/submit_all.sh
# --dependency=singleton makes jobs run one at a time: clean timings, and a 32-worker job
# (64 CPUs) never exceeds the group limit.
VERSIONS=${VERSIONS:-"processes dask polars"}
WORKER_LIST=${WORKER_LIST:-"2 4 8 16 32"}
REPS=${REPS:-1-5}
GB_PER_WORKER=${GB_PER_WORKER:-4}        # same memory rule for every version
for v in $VERSIONS; do
    for w in $WORKER_LIST; do
        mem=$((w * GB_PER_WORKER))
        if [ "$mem" -lt 8 ]; then mem=8; fi
        sbatch --cpus-per-task=$((2 * w)) --mem=${mem}G --array="$REPS" \
               --dependency=singleton \
               --export=ALL,VERSION="$v",WORKERS="$w" jobs/run.sbatch
    done
done
