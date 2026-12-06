"""Real local Dask/Parquet tests. All data and results are synthetic/temporary."""
import csv
import importlib.util
import math
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
import pytest

pytest.importorskip('pyarrow')
pytest.importorskip('distributed')
pytest.importorskip('vaderSentiment')
import pyarrow as pa
import pyarrow.parquet as pq
from src.aggregate import process_batch, to_table
from src.io_utils import RESULT_COLUMNS

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('member_e_runner', ROOT / 'scripts/run_dask.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

@pytest.fixture
def reviews(tmp_path):
    records = [(f'b{i % 3}', f'2024-{i % 2 + 1:02}', i % 5 + 1,
                ['Excellent friendly service!', 'Awful, I hated it.', 'A table.'][i % 3])
               for i in range(37)]
    directory = tmp_path / 'parts'
    directory.mkdir()
    for index, start in enumerate(range(0, len(records), 8)):
        values = records[start:start + 8]
        table = pa.table({c: [r[j] for r in values] for j, c in enumerate(runner.COLUMNS)})
        pq.write_table(table, directory / f'part-{index:04d}.parquet', row_group_size=3)
    return records, directory

@pytest.mark.parametrize('limit', [1, 8, 9, 19, 37, 100, None])
def test_exact_prefix(reviews, limit):
    records, directory = reviews
    tasks = runner.plan_parts(directory, limit)
    actual = [row for path, count in tasks for row in runner.read_part(path, count, 2)]
    assert actual == records[:limit]

def test_missing_input(tmp_path):
    with pytest.raises(ValueError): runner.plan_parts(tmp_path)
    with pytest.raises(ValueError): runner.plan_parts(tmp_path / 'absent.parquet')

@pytest.mark.parametrize('limit', [0, -1])
def test_invalid_limit(reviews, limit):
    with pytest.raises(ValueError): runner.plan_parts(reviews[1], limit)

def test_memory_budget(monkeypatch):
    monkeypatch.setenv('SLURM_MEM_PER_NODE', '131072')
    args = SimpleNamespace(workers=32, memory_limit=None)
    assert runner.memory_per_worker(args) == '3072MiB'
    args.memory_limit = '2GiB'
    assert runner.memory_per_worker(args) == '2GiB'
    args.memory_limit = None
    monkeypatch.delenv('SLURM_MEM_PER_NODE')
    assert runner.memory_per_worker(args) == 'auto'


def test_default_config_describes_policy_not_worker_count(monkeypatch):
    monkeypatch.setenv('SLURM_MEM_PER_NODE', '8192')
    args = SimpleNamespace(workers=1, memory_limit=None, max_in_flight=None, batch_rows=4096)
    baseline = runner.engine_config(args)
    args.workers = 4
    monkeypatch.setenv('SLURM_MEM_PER_NODE', '16384')
    assert runner.engine_config(args) == baseline
    assert 'max_in_flight_per_worker=2' in baseline
    args.max_in_flight = 8
    assert runner.engine_config(args) != baseline

@pytest.mark.parametrize('workers,limit', [(1, None), (2, None), (2, 19)])
def test_real_dask_matches_shared_scoring(reviews, tmp_path, workers, limit):
    records, directory = reviews
    output, results = tmp_path / 'table.csv', tmp_path / 'timings.csv'
    reference = tmp_path / 'reference.csv'
    expected = to_table(process_batch(records[:limit]))
    with reference.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(expected[0]))
        writer.writeheader()
        writer.writerows(expected)
    command = [sys.executable, str(ROOT / 'scripts/run_dask.py'), '--input', str(directory),
               '--workers', str(workers), '--batch-rows', '2', '--memory-limit', '512MiB',
               '--output', str(output), '--results', str(results), '--reference', str(reference)]
    if limit is not None: command += ['--n-reviews', str(limit)]
    run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stdout + run.stderr
    with output.open() as stream: actual = list(csv.DictReader(stream))
    assert len(actual) == len(expected)
    for a, b in zip(actual, expected):
        for key, value in b.items():
            if isinstance(value, str): assert a[key] == value
            else: assert math.isclose(float(a[key]), value, rel_tol=1e-9, abs_tol=1e-12)
    with results.open() as stream:
        reader = csv.DictReader(stream)
        assert reader.fieldnames == RESULT_COLUMNS
        row = next(reader)
        assert row['version'] == 'dask'
        assert int(row['workers']) == workers
        assert int(row['n_reviews']) == len(records[:limit])
        for key in ('read_s', 'score_s', 'aggregate_s'):
            assert math.isnan(float(row[key]))
        idle = float(row['idle_s'])
        assert math.isfinite(idle)
        assert 0 <= idle <= workers * float(row['compute_s']) + 0.001 * (workers + 1)
        assert math.isfinite(float(row['merge_s'])) and float(row['merge_s']) >= 0
        assert 'threads_per_worker=1' in row['config']
