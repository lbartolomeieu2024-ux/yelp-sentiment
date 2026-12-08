import ast, csv, hashlib, json, os, re, shutil
from pathlib import Path
from environment_guard import check, manifest

def main():
    import pyarrow as pa
    import pyarrow.parquet as pq
    from distributed import Client, LocalCluster
    from src.aggregate import process_batch, to_table
    from src.run_common import write_table
    from src.to_parquet import convert
    from src.validation import validate_table
    root = Path(os.environ['DASK312_ROOT'])
    expected = check()
    assert shutil.disk_usage(root).free >= 8 * 1024**3, 'Need at least 8 GiB free for saved tables.'
    for name, count_expected in [('DASK_FULL_REF', 6990280), ('DASK_SAMPLE_REF', 10000)]:
        with open(os.environ[name], newline='') as stream:
            total = sum(int(row['n_reviews']) for row in csv.DictReader(stream))
        assert total == count_expected, (name, total)
    files = sorted(Path('/home/pc36/data/yelp/parquet_64').glob('part-*.parquet'))
    assert files and sum(pq.read_metadata(path).num_rows for path in files) == 6990280
    with LocalCluster(n_workers=2, threads_per_worker=1, processes=True,
            host='127.0.0.1', dashboard_address=None, worker_dashboard_address=None,
            memory_limit='3072MiB') as cluster:
        with Client(cluster) as client:
            client.wait_for_workers(2)
            observed = client.run(manifest)
            assert len(observed) == 2 and all(value == expected for value in observed.values()), observed
    print('PASS: driver and spawned workers use the recorded Python 3.12 environment.', flush=True)
    old = os.environ['DASK312_PREVIOUS']
    error = (Path(old) / 'w1/timings/job43342/dask_w1_rep1_time_v.txt').read_text()
    key = ast.literal_eval(re.search(r'differs for (\(.*?\)): output=', error, re.S).group(1))
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    records = []
    for path in files:
        table = pq.read_table(str(path), columns=['business_id', 'month', 'stars', 'text'],
            filters=[('business_id', '=', key[0]), ('month', '=', key[1])], use_threads=False)
        records.extend((r['business_id'], r['month'], int(r['stars']), r['text']) for r in table.to_pylist())
    assert records, 'Disputed group not found.'
    with open(os.environ['DASK_FULL_REF'], newline='') as stream:
        row = next(r for r in csv.DictReader(stream) if (r['business_id'], r['month']) == key)
    write_table([row], root / 'disputed_reference.csv')
    write_table(to_table(process_batch(iter(records))), root / 'disputed_python312.csv')
    validate_table(root / 'disputed_reference.csv', root / 'disputed_python312.csv')
    sample = Path('/home/pc36/data/yelp/sample_10k.json')
    rows, _, _, parts = convert(str(sample), str(root / 'sample_parquet'), (sample.stat().st_size + 15) // 16)
    assert rows == 10000 and parts >= 4, (rows, parts)
    print('SAMPLE SHA256:', hashlib.sha256(sample.read_bytes()).hexdigest(), flush=True)
    print('PASS: disputed review matches the sequential reference; matching 10k Parquet prepared.', flush=True)
if __name__ == '__main__':
    main()
