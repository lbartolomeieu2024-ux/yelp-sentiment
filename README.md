# Parallel Sentiment Analysis of Yelp Business Reviews

Group project, Operating Systems and Parallel Computing (Prof. Matteo Turilli).

## Status
Setup in progress.

## Data
The Yelp Open Dataset is not included in this repository. See `docs/license.md`.
Raw and converted data are stored in `~/data/yelp/` on the cluster.


## Scaling plot (process-pool version)
Speedup and efficiency of the process pool against the sequential baseline, for 2, 4, 8 and 16 workers on the full file (about 7 M reviews).

1. Install the requirements (matplotlib is needed for the plot): `pip install -r requirements.txt`
2. Run the process pool on the cluster, one submission per worker count (workers = `--cpus-per-task`, three repetitions each). Run it from the repo folder:
   ```bash
   INPUT=/home/pc36/data/yelp/yelp_academic_dataset_review.json OUT=results \
   sbatch --cpus-per-task=8 --array=1-3%1 jobs/processes.sbatch
   ```
   A quick test on the 100k sample (2 workers): `sbatch --cpus-per-task=2 --array=1 jobs/processes.sbatch`
3. Draw the plot from the CSV files: `python scripts/plot_scaling.py`

It reads `results/pilot/sequential.csv` (sequential runs) and `results/pilot/processes.csv` (one row per pool run) and writes `results/scaling_plot.png` and `results/scaling_table.csv`. The baseline is the same program with one worker (median of the pool runs with 1 worker, as in Lecture 16). While those runs do not exist it falls back to the sequential runs on the same node and skips the Amdahl curve. The plot has four panels: time, speedup and efficiency against the number of workers, and the speedup against physical cores with the ideal line S = cores and Amdahl's law. Workers are Slurm CPUs and 2 CPUs are one core, so Amdahl is applied to cores, with the pool of 2 workers (one full core) as the baseline of that panel. The table also gives the serial fraction e estimated from each speedup.
