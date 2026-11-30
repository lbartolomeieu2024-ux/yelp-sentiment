"""Test the preflight's actual CSV comparison without Dask/model dependencies."""
import csv
import importlib.util
import subprocess
import sys
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('preflight', ROOT / 'scripts/validation/preflight_dask.py')
preflight = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preflight)
COLUMNS = ['business_id','month','n_reviews','share_pos','share_neu','share_neg','mean_compound','agreement']


def write(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS)
        writer.writeheader(); writer.writerows(rows)


@pytest.mark.parametrize('change', ['none','order','tiny_mean','mean','count','share','nonfinite','duplicate','missing'])
def test_compare_tables(tmp_path, change):
    rows = [dict(zip(COLUMNS, ['b1','2024-01',4,0.5,0.25,0.25,0.3,0.75])),
            dict(zip(COLUMNS, ['b2','2024-02',2,1,0,0,0.9,1]))]
    original, candidate = tmp_path / 'reference.csv', tmp_path / 'candidate.csv'
    write(original, rows)
    if change == 'order': rows.reverse()
    if change == 'tiny_mean': rows[0]['mean_compound'] += 1e-13
    if change == 'mean': rows[0]['mean_compound'] += 0.1
    if change == 'count': rows[0]['n_reviews'] += 1
    if change == 'share': rows[0]['share_pos'] += 0.01
    if change == 'nonfinite': rows[0]['mean_compound'] = 'NaN'
    if change == 'duplicate': rows.append(dict(rows[0]))
    if change == 'missing': rows.pop()
    write(candidate, rows)
    if change in ('none','order','tiny_mean'):
        assert preflight.compare(original, candidate) == 2
    else:
        with pytest.raises(ValueError): preflight.compare(original, candidate)


@pytest.mark.parametrize('options', [['--help'], ['--workers','0'], ['--expected-reviews','10']])
def test_preflight_arguments(options):
    result = subprocess.run([sys.executable, str(ROOT/'scripts/validation/preflight_dask.py'), *options],
                            cwd=ROOT, capture_output=True, text=True, timeout=10)
    assert result.returncode == (0 if options == ['--help'] else 2)
