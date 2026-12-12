import os, subprocess, sys
from pathlib import Path
phase, parent = sys.argv[1:]
root = Path(os.environ['DASK312_ROOT'])
args = ['sbatch', '--parsable', '--partition=cpu', '--nodelist=fortran', '--nodes=1', '--ntasks=1',
        '--export=ALL', '--dependency=afterok:' + parent]
if phase == 'profiles':
    args += ['--job-name=dask312-profiles', '--cpus-per-task=8', '--mem=32G', '--time=01:00:00',
             '--output=' + str(root / 'logs/profiles-%j.out'), str(root / 'scripts/profiles.sbatch')]
else:
    workers = int(phase)
    assert workers in (1, 2, 4, 8, 16, 32)
    args += ['--job-name=dask312-full', '--cpus-per-task=' + str(2 * workers),
             '--mem=' + str(max(16, 4 * workers)) + 'G', '--time=03:00:00', '--array=1-5%1',
             '--output=' + str(root / f'logs/w{workers}-%A_%a.out'), str(root / 'scripts/full.sbatch'), str(workers)]
    if workers == 1:
        args.insert(2, '--begin=' + os.environ['DASK312_START'])
env = {k: v for k, v in os.environ.items() if not k.startswith('SLURM_ARRAY_')}
result = subprocess.run(args, cwd=os.environ['DASK312_CODE'], env=env, text=True, capture_output=True, check=True)
job = result.stdout.strip().split(';')[0]
assert job.isdigit(), result.stdout
with (root / 'submitted.tsv').open('a') as stream:
    stream.write(f'{phase}\t{job}\n')
print(f'QUEUED: phase={phase}, job={job}', flush=True)
