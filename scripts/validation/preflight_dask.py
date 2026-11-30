"""Check Member E's runtime, tests, Parquet inputs and a small output comparison.

Run on the cluster, inside an allocation with enough CPUs for --workers.
This command never submits a Slurm job and never writes benchmark result rows.
"""
import argparse
import csv
import importlib.util
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def compare(reference, candidate):
    """Require exact keys/counts/shares and only tiny score-mean differences."""
    def read(path):
        with open(path, newline='') as stream:
            reader = csv.DictReader(stream)
            columns, rows = reader.fieldnames, {}
            for row in reader:
                key = row['business_id'], row['month']
                if key in rows: raise ValueError(f'Duplicate key: {key}')
                rows[key] = row
            return columns, rows
    columns, expected = read(reference)
    actual_columns, actual = read(candidate)
    if columns != actual_columns or expected.keys() != actual.keys():
        raise ValueError('Output columns or business/month groups differ')
    for key, row in expected.items():
        other = actual[key]
        if int(row['n_reviews']) != int(other['n_reviews']):
            raise ValueError(f'Review count differs for {key}')
        for name in ('share_pos', 'share_neu', 'share_neg', 'agreement', 'mean_compound'):
            a, b = float(row[name]), float(other[name])
            same = (math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12)
                    if name == 'mean_compound' else a == b)
            if not (math.isfinite(a) and math.isfinite(b) and same):
                raise ValueError(f'{name} differs for {key}: {a} vs {b}')
    return len(expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', help='optional real Parquet file or part directory')
    parser.add_argument('--expected-reviews', type=int, help='expected total rows, e.g. 6990280')
    parser.add_argument('--workers', type=int, default=2)
    parser.add_argument('--n-reviews', type=int, default=10000, help='pilot prefix size')
    args = parser.parse_args()
    if args.workers < 1 or args.n_reviews < 1:
        parser.error('workers and n-reviews must be positive')
    if args.expected_reviews is not None and not args.input:
        parser.error('--expected-reviews requires --input')
    dependencies = ('dask', 'distributed', 'pyarrow', 'polars', 'vaderSentiment', 'pytest')
    missing = [name for name in dependencies if importlib.util.find_spec(name) is None]
    if missing:
        print('BLOCKED: missing dependencies: ' + ', '.join(missing), file=sys.stderr)
        print(f'Install with: {sys.executable} -m pip install -r requirements.txt', file=sys.stderr)
        return 2

    # Limit hidden threads before Arrow/scoring imports, as in the real runner.
    from src.run_common import set_threads, write_table
    set_threads(1)
    import pyarrow.parquet as pq
    from src.aggregate import process_batch, to_table
    from src.dask_checks import plan_parts
    subprocess.run([sys.executable, '-m', 'pytest', 'tests/test_dask_checks.py',
                    'tests/test_dask_preflight.py', 'tests/test_dask.py', 'tests/test_timing.py', '-q'], cwd=ROOT, check=True)
    if not args.input:
        print('PASS: synthetic runtime/correctness tests. No real input was inspected.')
        return 0

    # Import the actual runner safely, without parsing its CLI or starting workers.
    spec = importlib.util.spec_from_file_location('dask_preflight_runner', ROOT / 'scripts/run_dask.py')
    runner = importlib.util.module_from_spec(spec); spec.loader.exec_module(runner)
    parts = plan_parts(args.input, None, pq.read_metadata)
    total = sum(n for _, n in parts)
    if args.expected_reviews is not None and total != args.expected_reviews:
        raise ValueError(f'Expected {args.expected_reviews} total rows; found {total}')
    for path, _ in parts:
        missing_columns = set(runner.COLUMNS) - set(pq.read_schema(path).names)
        if missing_columns: raise ValueError(f'{path}: missing {sorted(missing_columns)}')
    print(json.dumps({'input': str(Path(args.input).expanduser().resolve()),
                      'rows': total, 'nonempty_parts': len(parts),
                      'min_rows_per_part': min(n for _, n in parts),
                      'max_rows_per_part': max(n for _, n in parts),
                      'requested_workers': args.workers}, indent=2))
    if len(parts) < args.workers:
        print('WARNING: fewer parts than workers; re-split before final scaling runs.')

    with TemporaryDirectory(prefix='dask-preflight-') as directory:
        folder = Path(directory)
        reference, candidate = folder / 'reference.csv', folder / 'dask.csv'
        prefix = plan_parts(args.input, args.n_reviews, pq.read_metadata)
        records = (row for path, n in prefix for row in runner.read_part(path, n, 4096))
        write_table(to_table(process_batch(records)), str(reference))
        subprocess.run([sys.executable, str(ROOT / 'scripts/run_dask.py'), '--input', args.input,
                        '--workers', str(args.workers), '--n-reviews', str(args.n_reviews),
                        '--output', str(candidate), '--results', str(folder / 'pilot.csv'),
                        '--reference', str(reference)],
                       cwd=ROOT, check=True)
        groups = compare(reference, candidate)
        print(f'PASS: real-input prefix matches shared sequential scoring ({groups} groups).')
    print('Preflight passed. Scaling results still require the shared benchmark jobs.')
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        print(f'FAIL: {exc}', file=sys.stderr)
        raise SystemExit(1)
