"""Rebuild the Dask overnight handover from original cluster evidence.

Run inside the delivered package:
python build_overnight_handover.py --original evidence/original --overnight evidence/overnight --output rebuilt
Requires Python 3.10+, matplotlib, numpy, Pillow and reportlab.
No jobs are submitted and no input files are changed.
"""
import argparse
import csv
import hashlib
import html
import json
import math
import re
import shutil
from datetime import datetime
from pathlib import Path
from statistics import median, mean, stdev
from zipfile import ZipFile, ZIP_DEFLATED

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, Image, Spacer, PageBreak

WORKERS=(2,4,8,16,32)
BLUE='#235B86'
GRAY='#8A929A'
GREEN='#329183'


def rows(path):
    with path.open(newline='') as f:return sorted(list(csv.DictReader(f)),key=lambda r:int(r['repetition']))


def csv_write(path,data):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(data[0]));w.writeheader();w.writerows(data)


def check(data,w):
    assert len(data)==5
    assert {int(r['repetition']) for r in data}==set(range(1,6))
    for r in data:
        assert r['version']=='dask' and int(r['workers'])==w and int(r['n_reviews'])==6990280
        assert int(r['cpus'])==2*w and r['node']=='fortran'
        assert r['cache']=='warm'
        for value in ('batch_rows=4096','memory_limit=3072MiB','threads_per_worker=1','partition=file','merge=driver_in_place',f'max_in_flight={2*w}'):
            assert value in r['config']
        for key in ('elapsed_s','startup_s','compute_s','table_s','write_s','merge_s','read_s','score_s','idle_s'):
            assert math.isfinite(float(r[key])) and float(r[key])>=0
        assert abs(float(r['elapsed_s'])-sum(float(r[k]) for k in ('compute_s','table_s','write_s')))<=.002


def escape_rtf(text):
    result=''
    for c in text:
        if c in '\\{}':result+='\\'+c
        elif ord(c)>127:result+='\\u'+str(ord(c) if ord(c)<32768 else ord(c)-65536)+'?'
        else:result+=c
    return result


def rtf(path,blocks):
    result=[r'{\rtf1\ansi\deff0{\fonttbl{\f0 Times New Roman;}}\paperw12240\paperh15840\margl1080\margr1080\margt900\margb900\f0\fs24']
    for kind,text in blocks:
        style={'title':r'\pard\sa180\b\fs36 ','h':r'\pard\sb200\sa90\b\fs28 ','p':r'\pard\sa120\sl276\slmult1\b0\fs24 ','meta':r'\pard\sa150\b0\fs21 '}[kind]
        result.append(style+escape_rtf(text)+r'\b0\par')
    path.write_text('\n'.join(result)+'}',encoding='ascii')


def figure_save(fig,path):
    fig.savefig(path.with_suffix('.png'),dpi=220,bbox_inches='tight',facecolor='white')
    fig.savefig(path.with_suffix('.pdf'),bbox_inches='tight',facecolor='white')
    plt.close(fig)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--original',type=Path,required=True)
    parser.add_argument('--overnight',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    old,night,out=args.original.resolve(),args.overnight.resolve(),args.output.resolve()
    for source in (old,night):assert source!=out and not source.is_relative_to(out)
    out.mkdir(parents=True,exist_ok=True)
    figs=out/'figures';figs.mkdir(exist_ok=True)
    for label,source in (('original',old),('overnight',night)):
        target=out/'evidence'/label
        if source!=target:shutil.copytree(source,target,dirs_exist_ok=True)

    series={'original':{},'overnight':{}}
    summary=[];comparison=[];combined=[];profiles=[];stage_rows=[];starts=[]
    for label,source in (('original',old),('overnight',night)):
        for w in WORKERS:
            folder=source/(f'results/final/dask_strong/w{w}' if label=='original' else f'w{w}')
            data=rows(folder/'runs.csv');check(data,w);series[label][w]=data
            combined.extend({'series':label,**r} for r in data)
            times=[float(r['elapsed_s']) for r in data]
            summary.append({'series':label,'workers':w,'reviews':6990280,'input_files':80,'repetitions':5,
                            'median_s':median(times),'mean_s':mean(times),'sample_sd_s':stdev(times),
                            'min_s':min(times),'max_s':max(times),'sample_cv_pct':100*stdev(times)/mean(times),
                            'median_report_time_node_load':median(float(r['node_load']) for r in data)})
            stage_rows.append({'series':label,'workers':w,**{f'mean_{k}':mean(float(r[k]) for r in data)
                               for k in ('elapsed_s','startup_s','compute_s','merge_s','table_s','write_s','read_s','score_s','idle_s')}})
            for r in data:
                rep=int(r['repetition']);p=folder/f'profile/time_v_dask_w{w}_rep{rep}.txt';text=p.read_text()
                assert re.search(r'^\s*Exit status:\s*0\s*$',text,re.M)
                def field(key):
                    match=re.search(r'^\s*'+re.escape(key)+r':\s*(.*?)\s*$',text,re.M)
                    assert match,(str(p),key)
                    return match.group(1)
                profiles.append({'series':label,'workers':w,'repetition':rep,'slurm_job_id':r['slurm_job_id'],
                                 'exit_status':field('Exit status'),'time_wall_hms':field('Elapsed (wall clock) time (h:mm:ss or m:ss)'),
                                 'max_rss_kbytes_as_reported':field('Maximum resident set size (kbytes)'),
                                 'finalizer_messages':text.count('Exception ignored in: <Finalize'),
                                 'heartbeat_error_messages':text.count('Failed to communicate with scheduler during heartbeat.'),
                                 'traceback_headers':text.count('Traceback (most recent call last):')})
    assert len(combined)==50 and len(profiles)==50
    by={(r['series'],r['workers']):r for r in summary}
    for w in WORKERS:
        a,b=by['original',w],by['overnight',w]
        comparison.append({'workers':w,'original_median_s':a['median_s'],'overnight_median_s':b['median_s'],
                           'median_change_pct':100*(b['median_s']/a['median_s']-1),
                           'original_min_s':a['min_s'],'original_max_s':a['max_s'],
                           'overnight_min_s':b['min_s'],'overnight_max_s':b['max_s'],
                           'original_cv_pct':a['sample_cv_pct'],'overnight_cv_pct':b['sample_cv_pct'],
                           'original_median_report_time_node_load':a['median_report_time_node_load'],
                           'overnight_median_report_time_node_load':b['median_report_time_node_load'],
                           'overnight_improvement_vs_2_workers':by['overnight',2]['median_s']/b['median_s']})
    assert [by['overnight',w]['median_s'] for w in WORKERS]==[1417.273,815.563,428.592,219.231,128.178]

    # Validate the original comparison log and the newly supplied comparison log.
    for path in (old/'results/final/dask_strong/validation-42055.out',night/'logs/validation-42454.out'):
        text=path.read_text();assert text.count('3,404,085 matching groups.')==4
        for w in (4,8,16,32):assert f'PASS: 2 vs {w} workers' in text
    assert (night/'ALL_DONE').exists()
    submitted={r['workers']:r['job_id'] for r in csv.DictReader((night/'submitted.tsv').open(),delimiter='\t')}
    assert submitted=={'2':'42449','4':'42450','8':'42451','16':'42452','32':'42453','validation':'42454'}
    for w in WORKERS:
        text=(night/f'logs/w{w}-{submitted[str(w)]}.out').read_text()
        matches=re.findall(r'Starting workers=(\d+) repetition=(\d+) at (\S+)',text)
        assert len(matches)==5 and [int(m[1]) for m in matches]==list(range(1,6))
        for worker,rep,stamp in matches:
            assert int(worker)==w
            dt=datetime.fromisoformat(stamp)
            assert dt.isoformat()>='2026-12-05T03:00:00+01:00'
            starts.append({'workers':w,'repetition':int(rep),'start_time':stamp,'slurm_job_id':submitted[str(w)]})
    first_start=starts[0]['start_time']
    assert first_start=='2026-12-05T03:36:13+01:00'

    csv_write(out/'Dask_All_50_Runs.csv',combined)
    csv_write(out/'Dask_Series_Summary.csv',summary)
    csv_write(out/'Dask_Original_vs_Overnight.csv',comparison)
    csv_write(out/'Dask_Profile_Summary.csv',profiles)
    csv_write(out/'Dask_Timing_Stages.csv',stage_rows)
    csv_write(out/'Dask_Overnight_Start_Times.csv',starts)
    csv_write(out/'Dask_Overnight_25_Runs.csv',[r for w in WORKERS for r in series['overnight'][w]])
    tuning=[]
    for count in (8,16,32):
        data=rows(old/f'results_tuning/dask_800k_seed42/parts_{count}/runs.csv')
        assert len(data)==5
        vals=[float(r['elapsed_s']) for r in data]
        tuning.append({'files':count,'files_per_worker':count//4,'workers':4,'reviews':800000,'seed':42,'repetitions':5,
                       'median_s':median(vals),'min_s':min(vals),'max_s':max(vals)})
    csv_write(out/'Dask_Partition_Tuning_Summary.csv',tuning)

    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False,
                         'axes.edgecolor':'#C3CAD0','axes.labelcolor':'#253344','text.color':'#253344','grid.color':'#E3E7EB','pdf.fonttype':42})
    fig,ax=plt.subplots(figsize=(8,3.8));x=np.arange(5)
    for label,color,offset in (('original',GRAY,-.06),('overnight',BLUE,.06)):
        meds=[]
        for i,w in enumerate(WORKERS):
            vals=[float(r['elapsed_s']) for r in series[label][w]];meds.append(median(vals))
            ax.scatter(i+offset+np.linspace(-.035,.035,5),vals,color=color,alpha=.4,s=18,zorder=3)
            ax.vlines(i+offset,min(vals),max(vals),color=color,alpha=.55,lw=1)
        ax.plot(x+offset,meds,color=color,marker='o',label='Overnight rerun' if label=='overnight' else 'Original series',lw=2,zorder=4)
    for i,w in enumerate(WORKERS):
        m=by['overnight',w]['median_s']
        ax.annotate(f'{m:,.1f}',(i+.06,m),xytext=(8,10 if w!=2 else -22),textcoords='offset points',color=BLUE,fontsize=9)
    ax.set_xticks(x,WORKERS);ax.set_xlabel('Dask worker processes (one execution thread each)')
    ax.set_ylabel('Runner elapsed time (seconds)');ax.set_ylim(0,1950);ax.set_xlim(-.35,4.6)
    ax.grid(axis='y');ax.set_axisbelow(True)
    ax.set_title('Strong scaling: both series, all measurements retained',loc='left',fontweight='bold',pad=18)
    ax.legend(frameon=False,loc='upper right')
    fig.text(.13,-.02,'Fixed 6,990,280 reviews and 80 files. Lines: medians; dots: runs; vertical lines: observed min-max.',fontsize=8,color='#626B75')
    fig.tight_layout();figure_save(fig,figs/'Dask_Original_vs_Overnight')

    fig,(ax1,ax2)=plt.subplots(1,2,figsize=(8,3.3))
    for label,color,offset in (('original',GRAY,-.18),('overnight',BLUE,.18)):
        ax1.bar(x+offset,[by[label,w]['sample_cv_pct'] for w in WORKERS],width=.33,color=color,label=label.capitalize())
        ax2.plot(x,[by[label,w]['median_report_time_node_load'] for w in WORKERS],color=color,marker='o',label=label.capitalize())
    ax1.set_ylabel('Sample coefficient of variation (%)');ax1.set_ylim(0,13);ax1.set_title('Variability did not improve everywhere',loc='left',fontsize=10,fontweight='bold')
    ax2.set_ylabel('Median report-time node load');ax2.set_ylim(0,155);ax2.set_title('Node load differed between configurations',loc='left',fontsize=10,fontweight='bold')
    for ax in (ax1,ax2):
        ax.set_xticks(x,WORKERS);ax.set_xlabel('Worker processes');ax.grid(axis='y');ax.set_axisbelow(True)
    ax1.legend(frameon=False,fontsize=8);ax2.legend(frameon=False,fontsize=8)
    fig.text(.10,-.04,'Five runs per setting. CV = sample SD / mean. Node load describes the whole shared node, not CPU utilisation.',fontsize=8,color='#626B75')
    fig.tight_layout(w_pad=2.3);figure_save(fig,figs/'Dask_Variability_and_Node_Load')

    # Retain the existing tuning graph when it is available locally; rebuilding it is simple otherwise.
    fig,ax=plt.subplots(figsize=(8,3.6))
    for i,t in enumerate(tuning):
        vals=[float(r['elapsed_s']) for r in rows(old/f"results_tuning/dask_800k_seed42/parts_{t['files']}/runs.csv")]
        ax.scatter(i+np.linspace(-.08,.08,5),vals,color=BLUE,alpha=.5,s=27)
        ax.vlines(i,min(vals),max(vals),color=BLUE,alpha=.5)
        ax.hlines(median(vals),i-.17,i+.17,color=GREEN if t['files']==16 else BLUE,lw=3)
        ax.annotate(f"{median(vals):.3f}s",(i,max(vals)),xytext=(0,10),textcoords='offset points',ha='center')
    ax.set_xticks(range(3),['8 files\n2 per worker','16 files\n4 per worker','32 files\n8 per worker'])
    ax.set_ylabel('Runner elapsed time (seconds)');ax.set_ylim(78,119);ax.set_title('Partition tuning at four workers',loc='left',fontweight='bold',pad=18)
    ax.grid(axis='y');ax.set_axisbelow(True)
    fig.text(.13,-.02,'Same 800,000-review sample, seed 42; five runs per setting. Node load varied; trials were not interleaved.',fontsize=8,color='#626B75')
    fig.tight_layout();figure_save(fig,figs/'Dask_Partition_Tuning')

    report=[
        'We implemented Dask with separate processes and one execution thread per worker. Each task reads one Parquet file in 4,096-row batches and uses the shared VADER scoring and aggregation functions. The driver merges partial counters, with at most twice the worker count in outstanding tasks.',
        'Partition tuning used the same seeded 800,000-review sample with four workers and five repetitions. Median times for 8, 16 and 32 files were 84.422, 84.110 and 106.967 seconds. Sixteen files had the lowest observed median and narrowest range. We selected four files per worker as a starting setting for weak-scaling input creation; the 0.4% difference from eight files and varying node load limit causal conclusions.',
        'The scheduled rerun processed the fixed 6,990,280-review, 80-file dataset. Five repetitions at 2, 4, 8, 16 and 32 workers produced median times of 1,417.273, 815.563, 428.592, 219.231 and 128.178 seconds. The 32-worker median was 11.06 times faster than the two-worker median, and doubling from 16 to 32 workers gave 1.71-fold improvement. These ratios use Dask baselines, not sequential execution.',
        'Overnight scheduling did not eliminate contention: variability decreased at four worker counts but increased at two workers. Worker counts ran in a fixed order as node load changed, so the results do not isolate worker-count effects from changing conditions. We retain all trials and the original series.',
        'All 25 rerun profiles report exit status zero. The saved fifth-repetition tables match across 3,404,085 business/month groups. elapsed_s includes compute, table construction and CSV writing, excluding startup and shutdown. Final sequential-relative speedup and efficiency require the group baseline and weak-scaling data.'
    ]
    report_text='\n\n'.join(report)
    (out/'Member_E_Report_Section.md').write_text('# Member E: Dask\n\n'+report_text+'\n')
    rtf(out/'Member_E_Report_Section.rtf',[('title','Member E: Dask')]+[('p',t) for t in report])
    blocks=[('title','Member E Dask handover'),('meta','Salim Cherraj, 5 December 2026'),
            ('p','The requested overnight rerun is complete: 25 measurements, five at each of 2/4/8/16/32 workers. All 25 profiling logs report process exit status zero. The five saved repetition-five tables match across 3,404,085 groups. This handover retains both the original and overnight evidence.'),
            ('h','Overnight results compared with the original series')]
    for c in comparison:
        blocks.append(('p',f"{c['workers']} workers: overnight median {c['overnight_median_s']:,.3f}s, range {c['overnight_min_s']:,.3f}-{c['overnight_max_s']:,.3f}s; original median {c['original_median_s']:,.3f}s; median change {c['median_change_pct']:+.1f}%; CV {c['original_cv_pct']:.2f}% to {c['overnight_cv_pct']:.2f}%."))
    blocks += [('p','The overnight medians at 2 and 4 workers were 0.6% and 3.9% slower. At 8, 16 and 32 workers they were 8.3%, 12.3% and 23.0% faster. Variability decreased at 4/8/16/32 workers and increased at 2 workers. No observations were removed.'),
               ('h','What the schedule controlled'),('p','The first run started at 03:36:13 Madrid time on 5 December, after the requested 03:00 eligibility time. The 32-worker final measurement was recorded at 07:56:08. Five dependent Slurm jobs each ran five consecutive Python invocations in one allocation; validation ran in job 42454. Worker counts ran in the fixed order 2,4,8,16,32. The original measurements used separate array-task allocations.'),
               ('p','The dataset, file count, worker/thread settings, batch size, per-worker memory cap and shared runner were held fixed according to the supplied settings and logs. Background load, cache state and trial ordering were not experimentally controlled. Both series are retained separately; do not combine all ten observations per worker into one supposedly identical-condition sample or select only the fastest runs.'),
               ('h','Interpretation limits'),('p','Scheduling overnight is not a guarantee of quiet conditions. For example, the first two-worker run began with node load 59.30 and the runner reported 100.77 at completion. Node load is a whole-node diagnostic, not measured job CPU utilisation. At 16 and 32 workers the report-time median loads were 11.89 and 17.89, lower than the original 93.93 and 136.49. The observed association does not establish a causal load effect.'),
               ('p','The overnight two-worker-to-32-worker improvement is 11.06x; the 16-to-32-worker improvement is 1.71x. Neither is sequential-relative speedup. Changing node conditions across worker counts limit strong-scaling interpretation even within the rerun.'),
               ('h','Implementation and timing'),('p','Each worker is a separate process with one execution thread. One file forms one task; 4,096-row reading batches are internal to that task. The driver merges counters in place. The shared job requests 2 x workers Slurm CPUs and 4 x workers GiB, giving the recorded 3,072 MiB per-worker cap after reserving 25% of node-requested memory.'),
               ('p','elapsed_s = compute_s + table_s + write_s. Startup and shutdown are excluded. merge_s is inside compute_s. read_s and score_s are sums across tasks; score_s includes counter updates. idle_s is an estimated capacity gap, not measured operating-system CPU idle time. cache=warm is a label, not a controlled cache protocol. Profile RSS is not total simultaneous worker memory.'),
               ('p','For the median 32-worker overnight run (repetition 4), table construction plus CSV writing took 19.611 seconds, 15.3% of elapsed time. The 6.1773-second merge is already included inside compute.'),
               ('h','Validation scope and diagnostics'),('p','Original validation-42055.out and overnight validation-42454.out each compare the saved two-worker repetition-five table against the four other worker counts. Both pass across 3,404,085 groups. This checks five tables in each series, not all 50 outputs, and is not a direct original-versus-overnight output comparison. No fresh full-sequential comparison was supplied.'),
               ('p','The overnight profiles contain zero traceback headers, finalizer-cleanup messages or scheduler-heartbeat error messages. The original two- and four-worker profiles contain cleanup messages, and one original four-worker run logs a scheduler-heartbeat error. All 50 process exit statuses are zero; original diagnostics are retained.'),
               ('h','Partition setting for the group'),('p','Keep the same 80-file input for strong scaling. For weak-scaling input creation use PARTS_PER_WORKER=4 and EXTRA_dask="--batch-rows 4096", based on the 800,000-review, four-worker trial. This is a starting setting rather than an optimum established at every scale. Target 200,000 reviews per worker for the coordinated weak-scaling experiment.'),
               ('h','Remaining integration'),('p','Use the complete overnight series as the requested scheduled rerun and retain the original series as a comparison. Integrate the group weak-scaling results (not supplied here), the same-input sequential baseline, and the final report/presentation. Confirm completion of group-owned experiments with A/B/C. No additional Dask strong-scaling run is required to populate the requested five-by-five measurement matrix.'),
               ('h','Evidence'),('p','evidence/original and evidence/overnight preserve the supplied files unchanged. Derived CSVs, three PNG/PDF figures, editable report text and the reproduction script are included. Evidence_SHA256.csv records original-file hashes. No Yelp JSON/Parquet inputs or full aggregate table CSVs are included.')]
    rtf(out/'Salim_Dask_Handover.rtf',blocks)
    (out/'Salim_Dask_Handover.html').write_text('<!doctype html><html lang="en"><meta charset="utf-8"><title>Salim Dask overnight handover</title><style>body{max-width:850px;margin:40px auto;font:17px/1.5 Georgia;color:#263344}h1{font-size:30px}h2{font-size:22px;margin-top:30px}img{width:100%}</style>'+''.join(f'<{dict(title="h1",h="h2",meta="p",p="p")[k]}>{html.escape(t)}</{dict(title="h1",h="h2",meta="p",p="p")[k]}>'for k,t in blocks)+'<h2>Figures</h2>'+''.join(f'<img src="figures/{f}.png" alt="{f.replace("_"," ")}">'for f in ('Dask_Original_vs_Overnight','Dask_Variability_and_Node_Load','Dask_Partition_Tuning'))+'</html>')
    (out/'Weak_Scaling_Settings.env').write_text('# Settings only: submits no jobs.\n# Set partitions during input CREATION.\nexport PARTS_PER_WORKER=4\nexport EXTRA_dask="--batch-rows 4096"\n')
    (out/'Dask_Configuration.json').write_text(json.dumps({'owner':'Salim Cherraj','member':'E','status_date':'2026-12-05',
        'threads_per_worker':1,'processes':True,'batch_rows':4096,'max_in_flight':'2 * workers','memory_limit':'3072MiB per worker',
        'strong_input':'/home/pc36/data/yelp/parquet_64','reviews':6990280,'files':80,'worker_counts':list(WORKERS),'repetitions_per_series':5,
        'original_measurements':25,'overnight_measurements':25,'overnight_actual_first_start':first_start,'overnight_validation_job':42454,
        'PARTS_PER_WORKER':4,'EXTRA_dask':'--batch-rows 4096','weak_reviews_per_worker':200000,
        'pending_in_this_analysis':['Group weak-scaling results','Same-input group sequential baseline','Final report and GitHub integration']},indent=2)+'\n')

    # Three-page shareable PDF.
    styles=getSampleStyleSheet()
    styles.add(ParagraphStyle(name='T',fontName='Helvetica-Bold',fontSize=21,leading=25,textColor=colors.HexColor(BLUE),spaceAfter=12))
    styles.add(ParagraphStyle(name='H',fontName='Helvetica-Bold',fontSize=12,leading=15,spaceBefore=10,spaceAfter=5))
    styles.add(ParagraphStyle(name='B',fontName='Helvetica',fontSize=10.2,leading=14,spaceAfter=8))
    styles.add(ParagraphStyle(name='N',fontName='Helvetica',fontSize=8.5,leading=11,textColor=colors.HexColor('#626B75'),spaceAfter=7))
    styles.add(ParagraphStyle(name='C',fontName='Helvetica',fontSize=9,leading=11.5))
    story=[]
    def p(text,style='B'):story.append(Paragraph(html.escape(text),styles[style]))
    def chart(name,height):story.append(Image(str(figs/(name+'.png')),width=6.9*inch,height=height*inch,kind='proportional'))
    def table(headers,values,widths):
        data=[[Paragraph(html.escape(str(c)),styles['C']) for c in row]for row in [headers]+values]
        t=Table(data,colWidths=[v*inch for v in widths],repeatRows=1,hAlign='LEFT')
        t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#EAF0F5')),('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('LINEBELOW',(0,0),(-1,-1),.3,colors.HexColor('#DCE3E9'))]))
        story.append(t);story.append(Spacer(1,8))
    p('Dask overnight results and comparison','T')
    p('Salim Cherraj / Member E / 5 December 2026','N')
    p('The requested overnight rerun is complete: 25 measurements and successful saved-table validation. The 32-worker median is 128.178 seconds, 23.0% below the original series. Overnight scheduling did not improve every configuration.')
    chart('Dask_Original_vs_Overnight',3.0)
    table(['Workers','Original median (s)','Overnight median (s)','Overnight range (s)','Median change'],[[c['workers'],f"{c['original_median_s']:,.3f}",f"{c['overnight_median_s']:,.3f}",f"{c['overnight_min_s']:,.3f}-{c['overnight_max_s']:,.3f}",f"{c['median_change_pct']:+.1f}%"]for c in comparison],[.8,1.15,1.2,1.85,1.0])
    p('Five runs per setting. Fixed 6,990,280 reviews and 80 files on fortran. Negative change means a faster overnight median. Every observation is retained; no fastest-run selection.','N')
    p('What is complete','H')
    p('All 25 overnight profiles record exit status 0. The saved fifth-repetition tables at 2/4/8/16/32 workers match across 3,404,085 business/month groups. Original measurements and logs remain available for comparison.')
    p('What remains','H')
    p('Integrate the group weak-scaling data and same-input sequential baseline, then finish the group report and presentation. These inputs were not supplied for this analysis.')
    story.append(PageBreak())
    p('Did the overnight schedule reduce noise?','T')
    p('Partly. Variability decreased at 4, 8, 16 and 32 workers, but increased at 2 workers. The two-worker and four-worker medians were also slightly slower. These data do not establish that running after 3am guarantees quiet conditions.')
    chart('Dask_Variability_and_Node_Load',2.65)
    table(['Workers','Original CV','Overnight CV','Original node load','Overnight node load'],[[c['workers'],f"{c['original_cv_pct']:.2f}%",f"{c['overnight_cv_pct']:.2f}%",f"{c['original_median_report_time_node_load']:.2f}",f"{c['overnight_median_report_time_node_load']:.2f}"]for c in comparison],[.8,1.05,1.15,1.45,1.45])
    p('CV is the sample standard deviation divided by the mean. Node load is the median runner report-time value over five runs: it describes the whole shared node, not job CPU utilisation.','N')
    p('Actual timing and protocol','H')
    p('The first run started at 03:36:13 Madrid time on 5 December. The last 32-worker measurement was recorded at 07:56:08. Jobs 42449-42453 each ran five repetitions consecutively in one allocation; job 42454 then validated saved outputs. The original series used separate array-task allocations.')
    p('Limits on interpretation','H')
    p('Worker counts ran in the fixed order 2,4,8,16,32 while node conditions changed. The first two-worker run began at node load 59.30; the runner reported 100.77 at completion. Lower later load is consistent with the faster high-worker measurements, but load, time, cache state and allocation protocol were not independently controlled.')
    p('Keep the complete overnight series as the requested rerun and preserve the original comparison. Do not mix the two series or discard slow observations to make the scaling curve look cleaner.')
    story.append(PageBreak())
    p('Member E handover and analysis limits','T')
    p('Implementation and timing','H')
    p('Dask uses separate processes with one execution thread per worker. One Parquet file forms one task; 4,096-row batches are read inside each task. Shared VADER scoring and aggregation are followed by a driver merge. Outstanding tasks are bounded to twice the worker count. Resources remain 2 x workers Slurm CPUs and a 3,072 MiB per-worker memory cap.')
    p('elapsed_s = compute_s + table_s + write_s; startup and shutdown are excluded. merge_s is already inside compute_s. read_s and score_s are sums across tasks, and score_s includes counter updates. idle_s is an estimated capacity gap, not measured CPU idle time. cache=warm is a label rather than a controlled protocol.','N')
    p('Scaling result','H')
    p('The overnight two-to-32-worker improvement is 11.06x; doubling from 16 to 32 workers gives 1.71x. These ratios use Dask baselines. Sequential-relative speedup and efficiency still require the group baseline. In the median 32-worker run, output-table construction and CSV writing take 19.611 seconds, or 15.3% of elapsed time.')
    p('Partition setting for the group','H')
    p('The earlier four-worker, 800,000-review tuning experiment gave medians of 84.422, 84.110 and 106.967 seconds for 8,16,32 files. Sixteen files had the lowest observed median and narrowest range, but only a 0.4% median advantage over eight files. Changing load limits causal interpretation.')
    p('For weak-scaling input creation: PARTS_PER_WORKER=4 and EXTRA_dask="--batch-rows 4096", with 200,000 reviews per worker. Keep the existing 80-file input fixed for strong scaling. Four files per worker is a starting setting, not a universal optimum.')
    p('Correctness and diagnostics','H')
    p('Original and overnight validation logs each pass across 3,404,085 groups for their five saved repetition-five tables. This is not a check of every one of the 50 outputs, nor a direct comparison between the two series. Overnight profiles contain no traceback headers or the cleanup/heartbeat messages seen in some original logs; all 50 process exits are zero.')
    p('Group integration','H')
    p('A/B/C: provide or confirm the group weak-scaling data and sequential reference. Salim/group: use the enclosed editable report section, CSVs and figures in the final report and GitHub handover. The requested Dask strong-scaling measurement matrix is complete.')
    p('Source evidence: evidence/original and evidence/overnight in the companion archive. It includes all raw measurement CSVs, 50 profiles, validation logs, derived summaries, figure exports and the reproduction script. No Yelp raw inputs or full aggregate tables are included.','N')
    def footer(canvas,doc):
        canvas.setFont('Helvetica',8);canvas.setFillColor(colors.HexColor('#626B75'))
        canvas.drawString(.8*inch,.4*inch,'Member E / Original and overnight cluster evidence')
        canvas.drawRightString(7.7*inch,.4*inch,str(doc.page))
    pdf=out/'Salim_Dask_Results_Group_Update.pdf'
    SimpleDocTemplate(str(pdf),pagesize=(8.5*inch,11*inch),leftMargin=.8*inch,rightMargin=.8*inch,topMargin=.6*inch,bottomMargin=.65*inch,title='Salim Dask overnight results and comparison',author='Salim Cherraj').build(story,onFirstPage=footer,onLaterPages=footer)

    hashes=[{'path':str(p.relative_to(out)),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}for p in sorted((out/'evidence').rglob('*'))if p.is_file()]
    csv_write(out/'Evidence_SHA256.csv',hashes)
    checks={'strong_measurements':50,'original_measurements':25,'overnight_measurements':25,'profiles_exit_zero':50,
            'overnight_traceback_headers':sum(p['traceback_headers']for p in profiles if p['series']=='overnight'),
            'saved_tables_compared_per_series':5,'matching_groups':3404085,'cross_series_output_comparison':'Not supplied',
            'overnight_actual_first_start':first_start,'report_section_words':len(report_text.split()),
            'checks':'Unique repetitions; review counts; resource/configuration agreement; finite nonnegative times; elapsed-stage identity; zero process exits; original validation PASS lines; 25 start-time records.'}
    (out/'Analysis_Checks.json').write_text(json.dumps(checks,indent=2)+'\n')
    (out/'README.txt').write_text('''SALIM - MEMBER E DASK HANDOVER - UPDATED 5 DECEMBER 2026

START HERE
Salim_Dask_Results_Group_Update.pdf: three-page results and original/overnight comparison.
Salim_Dask_Handover.rtf: editable handover, opens in Word.
Member_E_Report_Section.rtf / .md: concise draft for the group report.
figures/: three figures exported as PNG and vector PDF.
Dask_Overnight_25_Runs.csv: fresh measurements, sorted by worker/repetition.
Dask_All_50_Runs.csv: combined measurements with explicit series labels.
Dask_Series_Summary.csv: medians, means, sample SD/CV and observed ranges.
Dask_Original_vs_Overnight.csv: changes and relative Dask timing ratios.
Dask_Timing_Stages.csv: stage means, not sequential wall-clock components for read/score.
Dask_Profile_Summary.csv: original /usr/bin/time RSS values and diagnostic counts.
Dask_Overnight_Start_Times.csv: actual run starts from the submitted-job logs.
Dask_Partition_Tuning_Summary.csv: original tuning experiment, retained unchanged in substance.
evidence/original and evidence/overnight: exact input evidence, preserved.
Evidence_SHA256.csv: input-file hashes; Analysis_Checks.json: validation record.
Weak_Scaling_Settings.env: configuration only; submits no jobs.

STATUS AND INTERPRETATION
All 25 overnight runs finished; saved fifth-repetition outputs match across worker counts.
Both series contain complete five-by-five strong-scaling measurements.
Overnight scheduling did not remove contention or improve every worker configuration.
Keep all observations and the two series separately. Do not select only the fastest runs.
Original: separate array-task allocations; overnight: five invocations per worker allocation.
Both use the same shared runner and input/worker settings recorded in the supplied logs.
Changing load, fixed trial order and uncontrolled cache state limit causal scaling claims.
T2/Tp ratios are not sequential-relative speedups. Group sequential and weak-scaling data
have not been supplied for this analysis; coordinate final integration with the group.
Validation covers one saved repetition-five table per worker count in each series.
No direct original-vs-overnight table comparison or fresh full-sequential comparison was supplied.

REPRODUCE
Python 3.10+ with matplotlib, numpy, Pillow and reportlab:
python build_overnight_handover.py --original evidence/original --overnight evidence/overnight --output rebuilt
This rebuilds summaries and figures locally and submits no cluster jobs.

GITHUB
The Dask implementation was already merged; this package contains results/documentation.
Place fresh w*/runs.csv and profiles under results/final/dask_strong_overnight_20261205/.
Keep original measurement paths intact. Place derived summaries and figures in an analysis folder.
Use the editable report text to update the existing Member E documentation after review.
Review git status / git diff and stage explicit small paths; avoid git add .
Do not commit Yelp JSON/Parquet inputs or the large business/month output table CSVs.
No Git commit, push or external group message was made by this analysis.
''')
    if Path(__file__).resolve()!=out/'build_overnight_handover.py':shutil.copy2(__file__,out/'build_overnight_handover.py')
    archive=out.parent/'Salim_Dask_Group_Handover.zip'
    with ZipFile(archive,'w',ZIP_DEFLATED)as z:
        for p in sorted(out.rglob('*')):
            if p.is_file():z.write(p,Path('Salim_Dask_Group_Handover')/p.relative_to(out))
    with ZipFile(archive)as z:assert z.testzip() is None
    print(json.dumps({'pdf':str(pdf),'archive':str(archive),'checks':checks,'comparison':comparison,'archive_bytes':archive.stat().st_size},indent=2))


if __name__=='__main__':main()
