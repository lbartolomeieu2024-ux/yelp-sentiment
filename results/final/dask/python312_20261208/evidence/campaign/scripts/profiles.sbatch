#!/bin/bash
set -euo pipefail
cd "$DASK312_CODE"
.venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py"
.venv/bin/python -u - <<'PY'
import csv, json, os
from pathlib import Path
from statistics import median
root = Path(os.environ['DASK312_ROOT'])
summary = []
for workers in (1, 2, 4, 8, 16, 32):
    rows = []
    for path in sorted((root / f'w{workers}/timings').glob(f'job*/dask_w{workers}_rep*.csv')):
        with path.open(newline='') as stream:
            rows.extend(csv.DictReader(stream))
    assert len(rows) == 5
    assert {int(r['repetition']) for r in rows} == set(range(1, 6))
    assert all(r['version'] == 'dask' and int(r['workers']) == workers and int(r['n_reviews']) == 6990280 for r in rows)
    for rep in range(1, 6):
        assert (root / f'state/w{workers}/rep_{rep}.done').is_file()
    times = [float(r['elapsed_s']) for r in rows]
    summary.append({'workers': workers, 'runs': 5, 'median_s': median(times), 'min_s': min(times), 'max_s': max(times)})
    print('PASS:', workers, 'workers, five results recorded after sequential validation.', flush=True)
with (root / 'series_summary.csv').open('w', newline='') as stream:
    writer = csv.DictWriter(stream, fieldnames=list(summary[0])); writer.writeheader(); writer.writerows(summary)
(root / 'FULL_VALIDATION_PASS').touch()
PY
export VERSION=dask WORKERS=4 DATASET=sample N_REVIEWS=10000 CACHE=warm
export INPUT_PARQUET="$DASK312_ROOT/sample_parquet" REFERENCE_TABLE="$DASK_SAMPLE_REF"
export OUT="$DASK312_ROOT/sample" TABLE_ROOT="$DASK312_ROOT/sample_tables"
export SLURM_ARRAY_TASK_ID=1
for mode in python syscalls; do
    export EXTRA="--batch-rows 4096 --memory-limit 3072MiB --profile $mode"
    bash jobs/run.sbatch
    .venv/bin/python "$DASK312_ROOT/scripts/environment_guard.py"
    touch "$DASK312_ROOT/${mode}_PASS"
done
touch "$DASK312_ROOT/ALL_DONE"
echo 'DONE: all 30 Python 3.12 full-data runs validated against sequential; both sample profiles passed.'
