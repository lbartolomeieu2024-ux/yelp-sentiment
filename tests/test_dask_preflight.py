"""Check the optional preflight CLI without duplicating src/validation tests."""
import importlib.util
import subprocess
import sys
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('preflight', ROOT / 'scripts/validation/preflight_dask.py')
preflight = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preflight)
def test_preflight_has_no_duplicate_table_comparison():
    assert not hasattr(preflight, "compare")


@pytest.mark.parametrize('options', [['--help'], ['--workers','0'], ['--expected-reviews','10']])
def test_preflight_arguments(options):
    result = subprocess.run([sys.executable, str(ROOT/'scripts/validation/preflight_dask.py'), *options],
                            cwd=ROOT, capture_output=True, text=True, timeout=10)
    assert result.returncode == (0 if options == ['--help'] else 2)
