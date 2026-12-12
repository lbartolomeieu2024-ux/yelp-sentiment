"""Audit and package the completed Dask Python 3.12 campaign.

Usage: python build_handover.py --source /path/to/dask312-campaign --output rebuilt
Requires matplotlib and reportlab for figures and PDF. Never submits cluster jobs.
"""
import argparse
import csv
import hashlib
import io
import json
import math
import pstats
import re
import shutil
from pathlib import Path
from statistics import median, mean, stdev
from xml.sax.saxutils import escape
from zipfile import ZipFile, ZIP_DEFLATED

WORKERS = (1, 2, 4, 8, 16, 32)
STAGES = ('startup', 'compute', 'read', 'score', 'merge', 'table', 'write')
FULL_REFERENCE = '/home/pc44/scratch/yelp_tables/job41564/sequential_w1_rep1.csv'
SAMPLE_REFERENCE = '/home/pc44/scratch/yelp_tables/job42419/sequential_w1_rep1.csv'
COMMIT = '06246e4ac84bc8c3fa3803a86df88bcc9fe5bc3b'


def read_csv(path):
    with path.open(newline='') as stream:
        return list(csv.DictReader(stream))


def write_csv(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def json_write(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + '\n')


def audit(source):
    for name in ('ALL_DONE', 'FULL_VALIDATION_PASS', 'PREFLIGHT_PASS', 'python_PASS', 'syscalls_PASS'):
        assert (source / name).is_file(), f'Missing {name}'
    assert (source / 'code_commit.txt').read_text().strip() == COMMIT
    assert 'full_reference=' + FULL_REFERENCE in (source / 'settings.txt').read_text()
    assert 'sample_reference=' + SAMPLE_REFERENCE in (source / 'settings.txt').read_text()
    env = json.loads((source / 'environment.json').read_text())
    assert env['python'] == '3.12.15'
    assert env['versions'] == {'dask': '2026.8.0', 'distributed': '2026.8.0',
        'pyarrow': '25.0.0', 'polars': '2.0.0', 'vaderSentiment': '3.3.2'}
    jobs = dict(line.split('\t') for line in (source / 'submitted.tsv').read_text().splitlines())
    recorded = {int(r['workers']): r for r in read_csv(source / 'series_summary.csv')}
    all_rows, summary, checks, validation, resources = [], [], [], [], []
    base = float(recorded[1]['median_s'])
    for workers in WORKERS:
        job = jobs[str(workers)]
        paths = sorted((source / f'w{workers}/timings').glob(f'job{job}/dask_w{workers}_rep*.csv'))
        assert len(paths) == 5
        rows = [r for p in paths for r in read_csv(p)]
        assert len(rows) == 5 and {int(r['repetition']) for r in rows} == set(range(1, 6))
        for row in rows:
            rep = int(row['repetition'])
            assert row['version'] == 'dask' and int(row['workers']) == workers
            assert int(row['n_reviews']) == 6990280 and int(row['cpus']) == 2 * workers
            assert row['node'] == 'fortran' and row['cache'] == 'warm'
            for value in ('timing=elapsed', 'warmup=synthetic', 'batch_rows=4096',
                          'memory_limit=3072MiB', 'threads_per_worker=1',
                          'partition=file', 'merge=driver_in_place', 'max_in_flight_per_worker=2'):
                assert value in row['config']
            for name in ('elapsed_s', 'startup_s', 'compute_s', 'merge_s', 'table_s', 'write_s', 'idle_s'):
                assert math.isfinite(float(row[name])) and float(row[name]) >= 0
            assert abs(float(row['elapsed_s']) - sum(float(row[k]) for k in ('compute_s', 'table_s', 'write_s'))) <= .002
            # Overlapping worker subdivisions intentionally remain unavailable.
            assert all(math.isnan(float(row[k])) for k in ('read_s', 'score_s', 'aggregate_s'))
            log_path = source / f'logs/w{workers}-{job}_{rep}.out'
            log = log_path.read_text()
            passes = [line for line in log.splitlines() if line.startswith('VALIDATION PASS:')]
            assert len(passes) == 1 and FULL_REFERENCE in passes[0]
            assert '(3404085 business/month groups)' in passes[0]
            assert f'/tables/job{job}/dask_w{workers}_rep{rep}.csv' in passes[0]
            assert (source / f'state/w{workers}/rep_{rep}.done').is_file()
            resource_path = source / f'w{workers}/timings/job{job}/dask_w{workers}_rep{rep}_time_v.txt'
            resource = resource_path.read_text()
            assert re.findall(r'Exit status: (\d+)', resource) == ['0']
            rss = int(re.search(r'Maximum resident set size \(kbytes\): (\d+)', resource).group(1))
            resources.append({'workers': workers, 'repetition': rep, 'max_rss_kb': rss,
                'resource_file': str(resource_path.relative_to(source)), 'exit_status': 0})
            validation.append({'dataset': 'full', 'workers': workers, 'repetition': rep,
                'groups': 3404085, 'status': 'PASS', 'reference': FULL_REFERENCE,
                'log': str(log_path.relative_to(source))})
            all_rows.append(row)
        times = [float(r['elapsed_s']) for r in rows]
        expected = recorded[workers]
        for key, actual in [('median_s', median(times)), ('min_s', min(times)), ('max_s', max(times))]:
            assert abs(float(expected[key]) - actual) < .000001
        summary.append({'workers': workers, 'allocated_cpus': 2 * workers, 'runs': 5,
            'median_s': median(times), 'min_s': min(times), 'max_s': max(times),
            'mean_s': mean(times), 'sample_stdev_s': stdev(times),
            'speedup_vs_dask_w1': base / median(times),
            'efficiency_vs_dask_w1_pct': 100 * base / median(times) / workers,
            'array_job': job})
        checks.append(f'{workers} workers: five rows, five matching sequential-validation logs, five exit-status-zero resource logs')
    profiles_log = (source / f"logs/profiles-{jobs['profiles']}.out").read_text()
    sample_passes = [line for line in profiles_log.splitlines() if line.startswith('VALIDATION PASS:')]
    assert len(sample_passes) == 2 and all(SAMPLE_REFERENCE in s and '(9961 business/month groups)' in s for s in sample_passes)
    python_dir = source / f"sample/profiles/python/job{jobs['profiles']}/dask_w4_rep1"
    syscall_dir = source / f"sample/profiles/syscalls/job{jobs['profiles']}/dask_w4_rep1"
    assert {p.stem for p in python_dir.glob('*.prof')} == set(STAGES)
    assert {p.stem for p in syscall_dir.glob('*.csv')} == set(STAGES)
    for mode in ('python', 'syscalls'):
        text = (source / f"sample/profiles/{mode}/job{jobs['profiles']}/dask_w4_rep1_time_v.txt").read_text()
        assert re.findall(r'Exit status: (\d+)', text) == ['0']
        validation.append({'dataset': 'sample_' + mode, 'workers': 4, 'repetition': 1,
            'groups': 9961, 'status': 'PASS', 'reference': SAMPLE_REFERENCE,
            'log': f"logs/profiles-{jobs['profiles']}.out"})
    assert not list((source / 'state').rglob('FAILED'))
    return all_rows, summary, validation, resources, env, checks, python_dir, syscall_dir


def write_rtf(path, paragraphs):
    def esc(text):
        result = ''
        for c in text:
            if c in '\\{}': result += '\\' + c
            elif ord(c) > 127: result += '\\u' + str(ord(c) if ord(c) < 32768 else ord(c) - 65536) + '?'
            else: result += c
        return result
    parts = [r'{\rtf1\ansi\deff0{\fonttbl{\f0 Arial;}}\paperw11906\paperh16838\margl1080\margr1080\margt900\margb900\f0\fs22']
    for kind, text in paragraphs:
        style = r'\pard\sb160\sa100\b\fs28 ' if kind == 'h' else r'\pard\sa100\sl264\slmult1\b0\fs22 '
        parts.append(style + esc(text) + r'\b0\par')
    path.write_text('\n'.join(parts) + '}', encoding='ascii')


def build(source, out):
    source, out = source.resolve(), out.resolve()
    assert source != out and not source.is_relative_to(out)
    out.mkdir(parents=True, exist_ok=True)
    rows, summary, validation, resources, env, checks, python_dir, syscall_dir = audit(source)
    evidence = out / 'evidence/campaign'
    shutil.copytree(source, evidence, ignore=shutil.ignore_patterns('__pycache__', '*.pyc'), dirs_exist_ok=True)
    write_csv(out / 'Dask_All_30_Runs.csv', sorted(rows, key=lambda r: (int(r['workers']), int(r['repetition']))))
    write_csv(out / 'Dask_Strong_Scaling_Summary.csv', summary)
    write_csv(out / 'Validation_Index.csv', validation)
    write_csv(out / 'Resource_Log_Index.csv', resources)
    stage_rows = []
    for w in WORKERS:
        subset = [r for r in rows if int(r['workers']) == w]
        stage_rows.append({'workers': w, **{k: median(float(r[k]) for r in subset)
            for k in ('startup_s', 'compute_s', 'merge_s', 'table_s', 'write_s', 'idle_s')}})
    write_csv(out / 'Dask_Stage_Medians.csv', stage_rows)
    python_stats, syscall_stats, top_functions = [], [], []
    profiles_text = []
    for stage in STAGES:
        stream = io.StringIO()
        stats = pstats.Stats(str(python_dir / f'{stage}.prof'), stream=stream)
        python_stats.append({'stage': stage, 'profile_total_internal_s': stats.total_tt,
            'total_calls': stats.total_calls, 'primitive_calls': stats.prim_calls})
        stats.strip_dirs().sort_stats('tottime').print_stats(15)
        profiles_text.append(stage.upper() + '\n' + stream.getvalue())
        for key, value in sorted(stats.stats.items(), key=lambda item: item[1][2], reverse=True)[:15]:
            cc, nc, tt, ct, _ = value
            top_functions.append({'stage': stage, 'function': f'{key[0]}:{key[1]}({key[2]})',
                'primitive_calls': cc, 'total_calls': nc, 'self_s': tt, 'cumulative_s': ct})
        calls = read_csv(syscall_dir / f'{stage}.csv')
        for item in calls:
            assert int(item['calls']) >= 0 and math.isfinite(float(item['traced_s'])) and float(item['traced_s']) >= 0
        for item in sorted(calls, key=lambda r: float(r['traced_s']), reverse=True):
            syscall_stats.append({'stage': stage, **item})
    write_csv(out / 'Python_Profile_Stages.csv', python_stats)
    write_csv(out / 'Python_Profile_Top_Functions.csv', top_functions)
    write_csv(out / 'Syscall_Profile_All_Stages.csv', syscall_stats)
    (out / 'Python_Profile_Readable.txt').write_text('\n\n'.join(profiles_text))
    warning = 'The w16 repetition-5 resource log includes a scheduler heartbeat communication error. Its output validated, timing row was saved and exit status was 0. Preserve this warning; it did not prevent successful completion.'
    json_write(out / 'Analysis_Checks.json', {'status': 'PASS', 'timing_records': 30,
        'full_sequential_validation_passes': 30, 'full_groups_per_run': 3404085,
        'reviews_per_full_run': 6990280, 'sample_profile_validation_passes': 2,
        'sample_groups': 9961, 'checks': checks, 'warnings': [warning],
        'limits': ['Full output tables and sequential references are not in the compact ZIP; output correctness is evidenced by the original cluster validation logs, not independently revalidated locally.',
            'read_s, score_s and aggregate_s are intentionally NaN in elapsed-mode parallel timing rows.',
            'All speedups use the one-worker Dask median, not a standalone sequential benchmark.',
            'cProfile instrumentation and combined worker statistics are diagnostic, not benchmark wall time; raw cumulative/call relationships can be distorted by nested profiling.',
            'Syscall durations overlap across threads/processes; counts can overlap stage boundaries. Raw trace was deleted by the shared profiler.']})
    figures = out / 'figures'; figures.mkdir(exist_ok=True)
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.size': 10, 'axes.spines.top': False, 'axes.spines.right': False})
    ws = list(WORKERS)
    med = [r['median_s'] for r in summary]
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 3.1))
    axes[0].errorbar(ws, med, yerr=[[r['median_s'] - r['min_s'] for r in summary], [r['max_s'] - r['median_s'] for r in summary]], marker='o', color='#195C86', capsize=4)
    axes[0].set(xscale='log', yscale='log', xlabel='Dask worker processes', ylabel='Elapsed seconds (log scale)', title='Full data: median and min-max (5 runs)')
    axes[1].plot(ws, [r['speedup_vs_dask_w1'] for r in summary], marker='o', color='#237B69', label='Measured vs Dask w1')
    axes[1].plot(ws, ws, '--', color='#9BA4AC', label='Ideal relative scaling')
    axes[1].set(xscale='log', xlabel='Dask worker processes', ylabel='Relative speedup', title='Strong scaling within Dask')
    for ax in axes:
        ax.set_xticks(ws, labels=[str(w) for w in ws]); ax.grid(alpha=.2)
    axes[1].legend(fontsize=8)
    fig.tight_layout()
    for ext in ('png', 'pdf'): fig.savefig(figures / f'Dask_Strong_Scaling.{ext}', dpi=220, bbox_inches='tight')
    plt.close(fig)
    lines = ['| Workers | Allocated CPUs | Runs | Median (s) | Min-max (s) | Speedup vs Dask w1 | Efficiency |',
             '|---:|---:|---:|---:|---:|---:|---:|']
    lines += [f"| {r['workers']} | {r['allocated_cpus']} | 5 | {r['median_s']:,.3f} | {r['min_s']:,.3f}-{r['max_s']:,.3f} | {r['speedup_vs_dask_w1']:.2f}x | {r['efficiency_vs_dask_w1_pct']:.1f}% |" for r in summary]
    table_md = '\n'.join(lines)
    paragraphs = [
        ('h', 'Salim Cherraj - Dask results and handover'),
        ('p', 'Completed campaign, 7-8 December 2026. All 30 full-data Dask outputs passed comparison with the same full-data sequential reference. Both requested 10k sample profiles also passed output validation. No further Slurm runs are required for these completed strong-scaling and profiling tasks.'),
        ('h', 'Results to use in the final analysis'),
        ('p', 'Use this Python 3.12 campaign as the primary Dask strong-scaling evidence. It contains five repetitions at each of 1, 2, 4, 8, 16 and 32 worker processes. Every full run processes 6,990,280 reviews and validates all 3,404,085 business/month groups. Earlier Python 3.11 results remain historical and should not be pooled with this campaign.'),
        ('p', 'Median runtime falls from 2,202.792 seconds with one Dask worker to 103.344 seconds with 32: a 21.32x speedup relative to one-worker Dask, and 66.6% efficiency relative to that baseline. This is not a speedup against a standalone sequential runner.'),
        ('h', 'Validation evidence and scope'),
        ('p', 'src/validation.py was invoked by the shared runner after writing each full-data output, outside the measured stages. Each of the 30 original Slurm logs contains VALIDATION PASS against Mario\'s sequential job41564 reference. Both sample profiles validate against sequential job42419 across 9,961 groups. Validation_Index.csv maps every check to its saved log. The compact package excludes the large output/reference tables; this handover audits their cluster validation evidence rather than repeating the comparisons locally.'),
        ('h', 'Runtime environment and experiment settings'),
        ('p', 'Code commit: ' + COMMIT + '. Python 3.12.15; Dask/distributed 2026.8.0; PyArrow 25.0.0; Polars 2.0.0; VADER 3.3.2. The recorded environment includes VADER source and lexicon SHA-256 values, and the launcher checks the environment before and after runs. It uses Mario\'s existing environment read-only.'),
        ('p', 'Node fortran; one worker thread per Dask process; one task per input Parquet file; 4,096-row batches; 3,072 MiB Dask memory limit per worker; at most 2 x workers tasks in flight; driver merges partial aggregates in place. The full input is /home/pc36/data/yelp/parquet_64. This is fixed-input strong scaling, with 2 x workers allocated Slurm CPUs. Worker counts and repetitions ran serially through dependencies.'),
        ('h', 'What the timing columns mean'),
        ('p', 'elapsed_s = compute_s + table_s + write_s. It excludes imports, cluster startup, synthetic warm-up, validation and shutdown. startup_s is recorded separately. Merge occurs inside compute and must not be added again. read_s, score_s and aggregate_s are intentionally NaN for these parallel elapsed-mode runs. idle_s measures unused task-occupancy capacity in worker-seconds, not operating-system CPU idle time. The warm cache label is metadata; it does not prove a controlled warm filesystem cache.'),
        ('h', 'Sample Python profiling'),
        ('p', 'Job43750 profiled the matching 10,000-review sample with four workers, separately from benchmark runs. All seven requested stages are saved as .prof files: startup, compute, read, score, merge, table and write. The scoring profile highlights VADER negation handling, string lowercasing and idiom processing. Driver compute includes event-loop and wait functions. Use these as qualitative diagnostics; instrumentation, nested profiling and combined worker statistics make their totals and cumulative counts unsuitable as additive wall-clock stage percentages.'),
        ('h', 'Sample syscall profiling'),
        ('p', 'The second sample run used strace with worker/thread following and produced seven stage CSVs. The score-stage summary includes futex, read, clock_nanosleep and epoll_wait. Their durations include waiting and overlap across threads/processes; read does not by itself identify disk I/O. Calls may overlap stage boundaries. Do not equate the sum of traced seconds with elapsed runtime or infer an I/O bottleneck from it. The shared profiler deletes the raw trace after producing these summaries.'),
        ('h', 'Why this campaign replaced the earlier one'),
        ('p', 'The earlier Python 3.11 Dask output disagreed with the team\'s Python 3.12 sequential reference for a near-zero VADER sum. The prior paired replay (job43621) showed that floating-point summation differed in sign between runtimes; VADER\'s punctuation adjustment amplified this into +0.1491 versus -0.1491. This was an environment compatibility issue for that disputed review. The new preflight reproduced the reference under Python 3.12, then every full output passed canonical validation. Neither the sequential reference nor the validator was relaxed. The old diagnostic replay log is outside this compact campaign archive.'),
        ('h', 'Limitations and remaining group work'),
        ('p', 'Node load and run order were not controlled. In the two-worker series, end-of-run load samples ranged from 3.8 to 721.18 and runtime ranged from 1,141.622 to 1,357.535 seconds. These are node-wide load snapshots, not process CPU utilization or proof of a causal timing effect. No outliers were discarded. Five repetitions support descriptive ranges, not strong significance claims.'),
        ('p', warning),
        ('p', 'The remaining work is to integrate these results and profiles into the group report/presentation, publish the evidence on GitHub, and select compatible sequential/other-method baselines for comparisons. This package does not establish completion of other members\' weak-scaling or profiling tasks. Keep full-data strong outputs separate from smaller weak-scaling inputs.'),
    ]
    md = '# Salim Cherraj - Dask Python 3.12 handover\n\n'
    for kind, text in paragraphs[1:]:
        md += ('## ' if kind == 'h' else '') + text + '\n\n'
        if text == 'Results to use in the final analysis': md += table_md + '\n\n'
    (out / 'Salim_Dask_Final_Report.md').write_text(md)
    write_rtf(out / 'Salim_Dask_Final_Report.rtf', paragraphs[:3] + [('p', '; '.join(f"{r['workers']} workers: median {r['median_s']:,.3f} s" for r in summary))] + paragraphs[3:])
    group_message = ('My Dask rerun is complete: five full-data runs each at 1, 2, 4, 8, 16 and 32 workers. All 30 outputs passed src/validation.py against Mario\'s full-data sequential reference, and the Python and syscall profiles on the matching 10k sample are done and validated too. We traced the earlier mismatch to Python 3.11 vs 3.12 floating-point summation inside VADER, so this campaign uses the matching Python 3.12 environment. The ZIP contains the report, timing CSVs, plots, validation logs and profiles. These are the Dask results to use for the final analysis; the earlier runs should be kept separate.\n')
    (out / 'Group_Message.txt').write_text(group_message)
    (out / 'README.md').write_text('# Dask Python 3.12 - completed campaign\n\n'
        'Start with Salim_Dask_Final_Report.pdf (three pages) or the editable RTF/Markdown version.\n\n'
        + table_md + '\n\nSpeedup baseline: one-worker Dask, not standalone sequential.\n\n'
        'Dask_All_30_Runs.csv preserves raw timing values (including intentional NaN subdivisions). '
        'Dask_Strong_Scaling_Summary.csv contains recomputed descriptive statistics. Validation_Index.csv maps 30 full checks and both profile checks to original logs. '
        'Analysis_Checks.json records audit checks and material limitations. evidence/campaign preserves the supplied evidence except generated Python bytecode. '
        'The large saved output tables, sequential references, raw review corpus and converted sample input are intentionally not included.\n\n'
        'Full reference: `' + FULL_REFERENCE + '`. Sample reference: `' + SAMPLE_REFERENCE + '`.\n\n'
        'Rebuild: `python build_handover.py --source evidence/campaign --output rebuilt`. Requires Python 3.10+, matplotlib and reportlab. No VADER scoring or Slurm submission occurs.\n\n'
        'Profile files are diagnostic only. See evidence/campaign/sample/profiles/syscalls/job43750/dask_w4_rep1/README.txt for tracing semantics. '
        'A scheduler-heartbeat warning appears in the w16 rep5 resource log, which also records exit status 0; that output passed validation.\n')
    shutil.copy2(Path(__file__), out / 'build_handover.py')
    create_pdf(out, summary, paragraphs)
    manifest = []
    for path in sorted(out.rglob('*')):
        if path.is_file() and path.name != 'Evidence_SHA256.csv':
            manifest.append({'path': str(path.relative_to(out)), 'bytes': path.stat().st_size,
                'sha256': hashlib.sha256(path.read_bytes()).hexdigest()})
    write_csv(out / 'Evidence_SHA256.csv', manifest)
    return out


def create_pdf(out, summary, paragraphs):
    from reportlab.lib import colors
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, Image, Spacer, PageBreak
    from reportlab.lib.enums import TA_LEFT
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name='BodyCustom', fontName='Helvetica', fontSize=9.0, leading=12.4, spaceAfter=7))
    styles.add(ParagraphStyle(name='HeadCustom', fontName='Helvetica-Bold', fontSize=11, leading=14, textColor=colors.HexColor('#195C86'), spaceBefore=8, spaceAfter=5))
    styles.add(ParagraphStyle(name='TitleCustom', fontName='Helvetica-Bold', fontSize=22, leading=26, textColor=colors.HexColor('#163C56'), spaceAfter=9))
    story = []
    def p(text, style='BodyCustom'): return Paragraph(escape(text), styles[style])
    def block(start, end):
        for kind, text in paragraphs[start:end]: story.append(p(text, 'HeadCustom' if kind == 'h' else 'BodyCustom'))
    story += [p('Dask: validated final results', 'TitleCustom'), p('Salim Cherraj | Member E | 8 December 2026')]
    block(1, 5)
    data = [['Workers', 'CPUs', 'Median (s)', 'Min-max (s)', 'Speedup*']]
    data += [[str(r['workers']), str(r['allocated_cpus']), f"{r['median_s']:,.3f}", f"{r['min_s']:,.3f}-{r['max_s']:,.3f}", f"{r['speedup_vs_dask_w1']:.2f}x"] for r in summary]
    t = Table(data, colWidths=[57, 48, 90, 150, 70], hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#195C86')), ('TEXTCOLOR',(0,0),(-1,0),colors.white), ('FONTNAME',(0,0),(-1,0),'Helvetica-Bold'), ('FONTSIZE',(0,0),(-1,-1),9), ('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.HexColor('#F0F5F8'),colors.white]), ('TOPPADDING',(0,0),(-1,-1),6), ('BOTTOMPADDING',(0,0),(-1,-1),6), ('ALIGN',(1,1),(-1,-1),'RIGHT')]))
    story += [t, Spacer(1,6), p('* Relative to one-worker Dask. Five repetitions per worker count; no timings discarded.'), Image(str(out/'figures/Dask_Strong_Scaling.png'), width=470, height=153)]
    block(5, 7)
    story.append(PageBreak())
    story.append(p('Method and profiling evidence', 'TitleCustom'))
    block(7, 16)
    story.append(PageBreak())
    story.append(p('Interpretation and handover', 'TitleCustom'))
    block(16, len(paragraphs))
    story.append(p('Evidence to cite', 'HeadCustom'))
    story.append(p('Full jobs: 43625 (w1), 43657 (w2), 43723 (w4), 43732 (w8), 43740 (w16), 43745 (w32). Preflight: 43624. Both sample profiles: 43750. See the included Validation_Index.csv, original Slurm logs, environment.json, code_commit.txt and raw timing/profile files.'))
    story.append(p('Full-data saved tables stay on the cluster in the completed campaign\'s tables/jobARRAY directory. Locate the campaign with ~/scratch/dask-python312-latest.txt. Preserve them for any independent revalidation.'))
    def footer(canvas, doc):
        canvas.setFont('Helvetica',8); canvas.setFillColor(colors.HexColor('#64717B'))
        canvas.drawString(40,25,'Yelp sentiment project | Dask Python 3.12 | Evidence checked 8 December 2026')
        canvas.drawRightString(555,25,str(doc.page))
    doc = SimpleDocTemplate(str(out/'Salim_Dask_Final_Report.pdf'), pagesize=(595.3,841.9),
        rightMargin=40, leftMargin=40, topMargin=36, bottomMargin=42,
        title='Salim Cherraj - Dask validated final results', author='Salim Cherraj')
    doc.build(story,onFirstPage=footer,onLaterPages=footer)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = build(args.source, args.output)
    print('PASS: audited 30 full-data timings/validations and both sample profiles.')
    print(result)
