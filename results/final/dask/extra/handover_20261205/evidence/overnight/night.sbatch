#!/bin/bash
set -euo pipefail
cd "$SLURM_SUBMIT_DIR"
: "${NIGHT_ROOT:?}"
: "${NIGHT_TABLES:?}"

if [[ "$1" == validate ]]; then
    .venv/bin/python -u - <<'PY'
import os
from pathlib import Path
from scripts.preflight_dask import compare
folder = Path(os.environ['NIGHT_TABLES'])
for workers in (4, 8, 16, 32):
    groups = compare(str(folder / 'w2_rep5.csv'),
                     str(folder / f'w{workers}_rep5.csv'))
    print(f'PASS: 2 vs {workers} workers: {groups:,} matching groups.', flush=True)
print('PASS: all five fresh saved full-data tables match.', flush=True)
PY
    touch "$NIGHT_ROOT/ALL_DONE"
    echo 'DONE: all 25 fresh runs and output validation completed.'
    exit 0
fi

case "$1" in 2|4|8|16|32) export WORKERS="$1" ;; *) exit 2 ;; esac
export VERSION=dask
export INPUT_PARQUET=/home/pc36/data/yelp/parquet_64
export N_REVIEWS=6990280
export EXTRA="--batch-rows 4096"
export CACHE=warm
export OUT="$NIGHT_ROOT/w$WORKERS"

for rep in 1 2 3 4 5; do
    echo "Starting workers=$WORKERS repetition=$rep at $(date -Is)"
    # The shared runner obtains its repetition label from this variable.
    # These are five consecutive runs inside one allocation, not an array.
    SLURM_ARRAY_TASK_ID="$rep" bash jobs/run.sbatch
done

.venv/bin/python - <<'PY'
import csv, math, os
from pathlib import Path
rows = list(csv.DictReader((Path(os.environ['OUT']) / 'runs.csv').open()))
assert len(rows) == 5
assert {int(r['repetition']) for r in rows} == set(range(1, 6))
assert all(r['version'] == 'dask'
           and int(r['workers']) == int(os.environ['WORKERS'])
           and int(r['n_reviews']) == 6990280
           and math.isfinite(float(r['elapsed_s']))
           and float(r['elapsed_s']) > 0 for r in rows)
print('PASS: five fresh timing rows checked.', flush=True)
PY
cp "$HOME/scratch/dask_w${WORKERS}_rep5.csv" \
   "$NIGHT_TABLES/w${WORKERS}_rep5.csv"
touch "$NIGHT_ROOT/w${WORKERS}.done"
