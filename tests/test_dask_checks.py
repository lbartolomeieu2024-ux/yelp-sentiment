"""Dependency-free tests of actual Dask planning and submission helpers.

Metadata and scheduler boundaries are simulated. These are not Dask/VADER
integration tests; tests/test_dask.py covers the real runtime separately.
"""
import csv
from pathlib import Path
from types import SimpleNamespace
import pytest
from src.dask_checks import consume_parts, memory_per_worker, plan_parts, validate_destinations
from src.io_utils import RESULT_COLUMNS


@pytest.fixture
def parts(tmp_path):
    counts = {}
    for i, count in enumerate([8, 8, 0, 8, 5]):
        p = tmp_path / f'part-{i:04d}.parquet'
        p.touch()
        counts[p.resolve()] = count
    def metadata(p):
        return SimpleNamespace(num_rows=counts[Path(p).resolve()])
    return tmp_path, counts, metadata


@pytest.mark.parametrize('limit', [1, 8, 9, 16, 19, 29, 100, None])
def test_prefix_plan(parts, limit):
    directory, counts, metadata = parts
    tasks = plan_parts(directory, limit, metadata)
    assert sum(n for _, n in tasks) == (29 if limit is None else min(limit, 29))
    assert [p for p, _ in tasks] == sorted(p for p, _ in tasks)
    assert all(0 < n <= counts[Path(p)] for p, n in tasks)


@pytest.mark.parametrize('limit', [0, -1])
def test_invalid_limit(parts, limit):
    with pytest.raises(ValueError, match='positive'):
        plan_parts(parts[0], limit, parts[2])


def test_missing_and_empty_input(tmp_path):
    for source in (tmp_path, tmp_path / 'missing.parquet'):
        with pytest.raises(ValueError, match='No Parquet'):
            plan_parts(source, None, lambda p: None)
    p = tmp_path / 'part-0000.parquet'; p.touch()
    with pytest.raises(ValueError, match='no reviews'):
        plan_parts(p, None, lambda p: SimpleNamespace(num_rows=0))


def test_single_file_prefix(parts):
    _, counts, metadata = parts
    p = next(iter(counts))
    assert plan_parts(p, 3, metadata) == [(str(p), 3)]


def test_memory_budget(monkeypatch):
    monkeypatch.setenv('SLURM_MEM_PER_NODE', '131072')
    args = SimpleNamespace(workers=32, memory_limit=None)
    assert memory_per_worker(args) == '3072MiB'
    args.memory_limit = '2GiB'
    assert memory_per_worker(args) == '2GiB'
    args.memory_limit = None
    monkeypatch.delenv('SLURM_MEM_PER_NODE')
    assert memory_per_worker(args) == 'auto'


@pytest.mark.parametrize('target', ['same_input', 'inside_input', 'same_outputs'])
def test_output_protection(tmp_path, target):
    source = tmp_path / 'parquet'; source.mkdir()
    output, results = tmp_path / 'table.csv', tmp_path / 'runs.csv'
    if target == 'same_input': output = source
    if target == 'inside_input': results = source / 'runs.csv'
    if target == 'same_outputs': output = results
    with pytest.raises(ValueError):
        validate_destinations(source, output, results)


@pytest.mark.parametrize('header', [None, [], RESULT_COLUMNS, ['version', 'elapsed_s']])
def test_existing_results_schema(tmp_path, header):
    source = tmp_path / 'input.parquet'; source.touch()
    results = tmp_path / 'runs.csv'
    if header is not None:
        with results.open('w', newline='') as stream:
            if header: csv.writer(stream).writerow(header)
    if header == ['version', 'elapsed_s']:
        with pytest.raises(ValueError, match='different CSV header'):
            validate_destinations(source, tmp_path / 'table.csv', results)
    else:
        validate_destinations(source, tmp_path / 'table.csv', results)


class FakeCompleted:
    def __init__(self): self.queue = []
    def add(self, future): self.queue.append(future)
    def __iter__(self):
        # Complete tasks out of submission order to exercise dynamic addition.
        while self.queue:
            yield self.queue.pop()


class FakeFuture:
    def __init__(self, client, work, args):
        self.client, self.work, self.args, self.released = client, work, args, False
    def result(self): return self.work(*self.args)
    def release(self):
        assert not self.released
        self.released = True
        self.client.active -= 1


class FakeClient:
    def __init__(self):
        self.active = self.peak = 0
        self.futures = []
    def submit(self, work, *args, pure):
        assert pure is False
        self.active += 1; self.peak = max(self.peak, self.active)
        future = FakeFuture(self, work, args)
        self.futures.append(future)
        return future


@pytest.mark.parametrize('window', [1, 2, 4, 20])
def test_bounded_submission_and_release(window):
    client, output = FakeClient(), []
    consume_parts(client, [(str(i), i) for i in range(10)],
                  lambda path, n, batch: (path, n, batch), 4096, window,
                  FakeCompleted, output.append)
    assert sorted(n for _, n, _ in output) == list(range(10))
    assert all(batch == 4096 for _, _, batch in output)
    assert client.peak <= min(window, 10) + 1  # includes the current completed result
    assert client.active == 0 and all(f.released for f in client.futures)


@pytest.mark.parametrize('failure', ['worker', 'merge'])
def test_error_releases_outstanding_results(failure):
    client = FakeClient()
    def work(path, count, batch):
        if failure == 'worker': raise RuntimeError('worker failed')
        return count
    def accept(result): raise RuntimeError('merge failed')
    with pytest.raises(RuntimeError):
        consume_parts(client, [('a', 1), ('b', 2), ('c', 3)], work, 4096,
                      2, FakeCompleted, accept)
    assert client.active == 0 and all(f.released for f in client.futures)


def test_invalid_submission_window():
    with pytest.raises(ValueError, match='positive'):
        consume_parts(None, [], None, 1, 0, FakeCompleted, None)
