SALIM - MEMBER E DASK HANDOVER - UPDATED 5 DECEMBER 2026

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
