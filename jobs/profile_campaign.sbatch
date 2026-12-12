#!/bin/bash
# Profiling campaign: every method and worker count on one 1,000,000-review sample, with
# Python (cProfile) and syscall (strace) profiling. Diagnostic only: no benchmark timing rows.
# Every run goes through the shared jobs/run.sbatch, one at a time, inside this allocation.
#
# Prepare the inputs once (see docs/profiling.md), then submit from the repository root:
#   sbatch jobs/profile_campaign.sbatch
# Resume after an interruption: submit the same command again. Combinations that are already
# "complete" in the campaign index are skipped; new runs go to new job<id> folders.
# Progress:   tail -f slurm-profile-campaign-<jobid>.out
# Index:      results/final/profile_campaign/campaign_index.csv
#SBATCH --job-name=profile-campaign
#SBATCH --partition=cpu
#SBATCH --nodelist=fortran
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=64
#SBATCH --mem=128G
#SBATCH --time=48:00:00
#SBATCH --output=slurm-%x-%j.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# ---- settings (override with environment variables when submitting) ----
N=${N:-1000000}
INPUT_JSON=${INPUT_JSON:-$HOME/data/yelp/sample_1m.json}
INPUT_PARQUET=${INPUT_PARQUET:-$HOME/data/yelp/sample_1m_parquet_4mb}
PROCESS_BATCH_BYTES=${PROCESS_BATCH_BYTES:-4194304}     # 4 MiB pieces (benchmark default: 64 MiB)
PROCESS_START_METHOD=${PROCESS_START_METHOD:-fork}      # same as the benchmark; checked under cProfile
DASK_MEMORY=${DASK_MEMORY:-3072MiB}                     # per worker, as in the final Dask campaign
MIN_TASKS=${MIN_TASKS:-128}
METHODS=${METHODS:-"sequential processes dask polars polars_processes"}
WORKER_LIST=${WORKER_LIST:-"1 2 4 8 16 32"}
MODES=${MODES:-"python syscalls"}
CAMPAIGN=${CAMPAIGN:-profile_1m}
CAMPAIGN_SCRATCH=${CAMPAIGN_SCRATCH:-$HOME/scratch/$CAMPAIGN}  # tables and reference, outside Git (not $SCRATCH: the cluster sets it)
INDEX_DIR=${INDEX_DIR:-results/final/profile_campaign}
INDEX=$INDEX_DIR/campaign_index.csv
REFERENCE_TABLE=${REFERENCE_TABLE:-}
PY=.venv/bin/python
TOOL="$PY scripts/validation/profile_campaign.py"

declare -A OUT_OF=(
    [sequential]=results/sequential
    [processes]=results/final/processes/sample
    [dask]=results/final/dask/sample
    [polars]=results/final/polars/sample
    [polars_processes]=results/final/polars_processes/profile
)
declare -A EXTRA_OF=(
    [sequential]=""
    [processes]="--batch-size $PROCESS_BATCH_BYTES --start-method $PROCESS_START_METHOD"
    [dask]="--memory-limit $DASK_MEMORY"
    [polars]=""
    [polars_processes]=""
)
declare -A SETTING_OF=(
    [sequential]="one process"
    [processes]="batch_size=$PROCESS_BATCH_BYTES bytes (JSON byte ranges)"
    [dask]="one task per Parquet part; batch_rows=4096; memory_limit=$DASK_MEMORY"
    [polars]="Polars threads=workers; one table; map_elements"
    [polars_processes]="batch_rows=1024 (slices of Parquet parts)"
)
declare -A START_OF=(
    [sequential]="none"
    [processes]="$PROCESS_START_METHOD"
    [dask]="dask LocalCluster default (spawn)"
    [polars]="threads"
    [polars_processes]="spawn"
)

say() { echo "$(date -Is) $*"; }
for workers in $WORKER_LIST; do
    if (( 2 * workers > SLURM_CPUS_PER_TASK )); then
        echo "ERROR: $workers workers need $((2 * workers)) CPUs; this job has $SLURM_CPUS_PER_TASK" >&2
        exit 1
    fi
done
for path in "$INPUT_JSON" "$INPUT_PARQUET" "$PY"; do
    [ -e "$path" ] || { echo "ERROR: missing $path (see docs/profiling.md)" >&2; exit 1; }
done

# ---- provenance: script, settings, code and package versions ----
mkdir -p "$INDEX_DIR" "$CAMPAIGN_SCRATCH"
for method in $METHODS; do mkdir -p "${OUT_OF[$method]}/slurm_logs"; done
RECORD=$INDEX_DIR/job${SLURM_JOB_ID}
cp "$0" "$RECORD.campaign.sbatch" 2>/dev/null || cp jobs/profile_campaign.sbatch "$RECORD.campaign.sbatch"
{
    echo "job=$SLURM_JOB_ID node=$(hostname) start=$(date -Is)"
    echo "commit=$(git rev-parse HEAD) dirty_files=$(git status --porcelain --untracked-files=no | wc -l)"
    echo "N=$N INPUT_JSON=$INPUT_JSON INPUT_PARQUET=$INPUT_PARQUET"
    echo "PROCESS_BATCH_BYTES=$PROCESS_BATCH_BYTES PROCESS_START_METHOD=$PROCESS_START_METHOD DASK_MEMORY=$DASK_MEMORY"
    echo "METHODS=$METHODS WORKER_LIST=$WORKER_LIST MODES=$MODES CAMPAIGN_SCRATCH=$CAMPAIGN_SCRATCH"
    echo "python=$($PY --version 2>&1) strace=$(strace -V 2>&1 | head -1)"
    $PY -m pip freeze 2>/dev/null
} > "$RECORD.environment.txt"

# ---- checks before any run: same reviews in both inputs, enough tasks ----
say "checking inputs"
$TOOL inputs --json "$INPUT_JSON" --parquet "$INPUT_PARQUET" --n "$N" \
    --manifest "$INDEX_DIR/inputs.json"
$TOOL tasks --json "$INPUT_JSON" --parquet "$INPUT_PARQUET" --batch-bytes "$PROCESS_BATCH_BYTES" \
    --workers "$WORKER_LIST" --min-tasks "$MIN_TASKS" --output "$INDEX_DIR/tasks.json"

export INPUT_JSON INPUT_PARQUET N_REVIEWS=""
export SLURM_ARRAY_TASK_ID=1      # run.sbatch names the runs ..._rep1
export POLARS_MAX_THREADS=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1

# ---- correctness reference: one normal sequential run of this exact sample ----
if [ -z "$REFERENCE_TABLE" ] && [ -s "$CAMPAIGN_SCRATCH/reference.path" ]; then
    REFERENCE_TABLE=$(cat "$CAMPAIGN_SCRATCH/reference.path")
fi
if [ -z "$REFERENCE_TABLE" ] || [ ! -s "$REFERENCE_TABLE" ]; then
    say "creating the sequential reference of the $N-review sample"
    log=results/sequential/slurm_logs/profile-campaign-${SLURM_JOB_ID}-reference.out
    VERSION=sequential WORKERS=1 OUT="$CAMPAIGN_SCRATCH/reference" TABLE_ROOT="$CAMPAIGN_SCRATCH/reference_tables" \
        REFERENCE_TABLE="" EXTRA="" \
        srun --exclusive --exact --ntasks=1 --cpus-per-task=2 --export=ALL \
        bash jobs/run.sbatch > "$log" 2>&1
    grep -q "REFERENCE CREATED" "$log" || { echo "ERROR: reference not created, see $log" >&2; exit 1; }
    REFERENCE_TABLE=$CAMPAIGN_SCRATCH/reference_tables/job${SLURM_JOB_ID}/sequential_w1_rep1.csv
    echo "$REFERENCE_TABLE" > "$CAMPAIGN_SCRATCH/reference.path"
fi
export REFERENCE_TABLE
say "reference: $REFERENCE_TABLE"

# ---- the campaign: one run at a time; stop at the first failed run or validation ----
total=0; for mode in $MODES; do for method in $METHODS; do
    if [ "$method" = sequential ]; then total=$((total + 1)); else for w in $WORKER_LIST; do total=$((total + 1)); done; fi
done; done
count=0
for mode in $MODES; do
    for method in $METHODS; do
        list=$WORKER_LIST; [ "$method" = sequential ] && list=1
        for workers in $list; do
            count=$((count + 1))
            if $TOOL done --index "$INDEX" --mode "$mode" --method "$method" --workers "$workers"; then
                say "[$count/$total] $mode $method w$workers: already complete, skipped"
                continue
            fi
            out=${OUT_OF[$method]}
            name=${method}_w${workers}_rep1
            log=$out/slurm_logs/profile-campaign-${SLURM_JOB_ID}-${mode}-${name}.out
            say "[$count/$total] $mode $method w$workers: started, log $log"
            set +e
            VERSION=$method WORKERS=$workers OUT="$out" TABLE_ROOT="$CAMPAIGN_SCRATCH/tables_$mode" \
                EXTRA="--profile $mode ${EXTRA_OF[$method]}" \
                srun --exclusive --exact --ntasks=1 --cpus-per-task=$((2 * workers)) --export=ALL \
                bash -c 'echo "step=${SLURM_JOB_ID}.${SLURM_STEP_ID}"; exec bash jobs/run.sbatch' > "$log" 2>&1
            status=$?
            set -e
            $TOOL record --index "$INDEX" --campaign "$CAMPAIGN" --mode "$mode" --method "$method" \
                --workers "$workers" --n-reviews "$N" --returncode "$status" \
                --profile-dir "$out/profiles/$mode/job${SLURM_JOB_ID}/$name" --log "$log" \
                --task-setting "${SETTING_OF[$method]}" --start-method "${START_OF[$method]}" \
                || { say "STOPPED at $mode $method w$workers: see $log and the index"; exit 1; }
        done
    done
done
$TOOL summary --index "$INDEX" --methods "$METHODS" --workers "$WORKER_LIST" --modes "$MODES"
say "campaign completed"
