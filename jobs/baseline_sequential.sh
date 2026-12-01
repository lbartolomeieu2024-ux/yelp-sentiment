#!/bin/bash
# Submit the sequential baseline using the same shared job as the parallel runs.
# Run these commands in the cluster terminal, from the repository folder.
#
# Create a full-data reference (default: one worker, one run):
#   bash jobs/baseline_sequential.sh
#
# Create a reference using the prepared 10k sample:
#   DATASET=sample bash jobs/baseline_sequential.sh
#
# WAIT for completion, then find "output=" in the Slurm log. Use that CSV as
# REFERENCE_TABLE for later runs on the same input and number of reviews.
# To create a fresh reference, leave REFERENCE_TABLE unset. If it is already
# exported, the sequential output will also be checked against that reference.
#
# Record five sequential measurements:
#   REPS=1-5 bash jobs/baseline_sequential.sh
#
# Profile once (choose python or syscalls; no benchmark timing rows):
#   EXTRA="--profile python" bash jobs/baseline_sequential.sh
#   EXTRA="--profile syscalls" bash jobs/baseline_sequential.sh
#
# Full/sample inputs, output paths and other settings come from run.sbatch.
# INPUT_JSON, N_REVIEWS, OUT and REFERENCE_TABLE overrides still work.

set -euo pipefail

VERSIONS=sequential WORKER_LIST=1 REPS="${REPS:-1}" \
    bash "$(dirname "${BASH_SOURCE[0]}")/submit_all.sh"
