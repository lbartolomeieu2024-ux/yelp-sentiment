import hashlib, importlib, json, os, platform, sys
from importlib.metadata import version
from pathlib import Path
EXPECTED = {'dask': '2026.8.0', 'distributed': '2026.8.0', 'pyarrow': '25.0.0', 'polars': '2.0.0', 'vaderSentiment': '3.3.2'}
def manifest():
    versions = {}
    for name in EXPECTED:
        importlib.import_module(name)
        versions[name] = version(name)
    import vaderSentiment.vaderSentiment as vader
    folder = Path(vader.__file__).parent
    hashes = {name: hashlib.sha256((folder / name).read_bytes()).hexdigest()
              for name in ('vaderSentiment.py', 'vader_lexicon.txt', 'emoji_utf8_lexicon.txt')}
    return {'python': platform.python_version(), 'build': sys.version, 'versions': versions, 'vader_sha256': hashes}
def check():
    actual = manifest()
    assert actual['python'] == '3.12.15', actual
    assert actual['versions'] == EXPECTED, actual
    assert actual == json.loads((Path(os.environ['DASK312_ROOT']) / 'environment.json').read_text()), 'Environment changed; refusing mixed measurements.'
    return actual
if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'capture':
        actual = manifest()
        assert actual['python'] == '3.12.15' and actual['versions'] == EXPECTED, actual
        (Path(os.environ['DASK312_ROOT']) / 'environment.json').write_text(json.dumps(actual, indent=2) + '\n')
        print(json.dumps(actual, indent=2))
    else:
        check()
