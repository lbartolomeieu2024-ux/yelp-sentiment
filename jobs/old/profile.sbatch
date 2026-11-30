#!/bin/bash
# Profiling of the sequential baseline on a 100k-review sample (Member C).
# Submit from the repo folder:   sbatch jobs/old/profile.sbatch
#SBATCH --job-name=seq-profile
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=1x
#SBATCH --mem=4G
#SBATCH --time=01:00:00
#SBATCH --output=slurm-%x-%j.out

source ~/yelp-venv/bin/activate
set -euo pipefail                      # stop at the first error
cd "$SLURM_SUBMIT_DIR"                 # the folder where you ran sbatch (the repo)

# ---- settings: change these 2 lines when B gives you the real 100k sample ----
SAMPLE=/home/pc36/data/yelp/sample_100k.json   # real 100k sample (B); test with ~/scratch/syn_100k.json
OUT=results/profile
OUT=results/profile                   # TEST folder; real run: results/profile


export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1   # no hidden extra threads
mkdir -p "$OUT"
RUNS="$OUT/profile_runs.csv"           # clean runs, nothing attached: these are the numbers we report
EXTRA="$OUT/instrumented_runs.csv"     # runs under time/cProfile/strace: kept apart
TABLE=~/scratch/seq_100k_table.csv     # output table stays outside the repo (Yelp licence)
SEQ="python scripts/old/run_sequential_profile.py --input $SAMPLE --output $TABLE"

# 0. Where we ran: node, CPU model, load (to explain outliers later)
{
  echo "job=$SLURM_JOB_ID node=$(hostname) date=$(date -Is)"
  echo "cpus allocated by Slurm: $SLURM_CPUS_ON_NODE | cores we may run on: $(taskset -cp $$) | load: $(cat /proc/loadavg)"
  lscpu | grep -E "Model name|^CPU\(s\)|Thread\(s\) per core|L2 cache|L3 cache"
  python --version
  pip show vaderSentiment | grep Version
} > "$OUT/node_info.txt"

# 1. /usr/bin/time -v: user vs system vs wall time, max memory, context switches
/usr/bin/time -v $SEQ --results "$EXTRA" 2> "$OUT/time_v.txt"

# 2. Step timings, 3 repetitions each: read only, VADER only, full
for rep in 1 2 3; do
  $SEQ --mode read  --repetition $rep --results "$RUNS"
  $SEQ --mode score --repetition $rep --results "$RUNS"
  $SEQ --mode full  --repetition $rep --results "$RUNS"
done

# 3. cProfile: which functions use the time (it slows Python ~3-4x: read it as shares, not seconds)
python -m cProfile -o "$OUT/cprofile.prof" scripts/old/run_sequential_profile.py \
       --input $SAMPLE --output $TABLE --results "$EXTRA"
python - "$OUT" > "$OUT/cprofile_top.txt" <<'EOF'
import pstats, sys
s = pstats.Stats(sys.argv[1] + "/cprofile.prof")
print("==== top 20 by tottime (time inside the function itself) ====")
s.sort_stats("tottime").print_stats(20)
print("==== top 20 by cumtime (the function + everything it calls) ====")
s.sort_stats("cumtime").print_stats(20)
EOF

# 4. strace -c -f: count system calls (requests to the operating system: read file, allocate memory...)
strace -c -f -o "$OUT/strace.txt" $SEQ --results "$EXTRA"

echo "done: results in $OUT"
