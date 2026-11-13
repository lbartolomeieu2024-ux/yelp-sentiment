# Dataset license review

- Dataset: Yelp Open Dataset, JSON package (`yelp_academic_dataset_review.json`).
- Source page: https://business.yelp.com/data/resources/open-dataset/
- Terms: `Dataset_User_Agreement.pdf` (Yelp Dataset Terms of Use, last updated 16 Feb 2021, included in the download) and https://terms.yelp.com/tos/
- Date checked: 13 Nov 2026.
- Review file: 5.0 GB decompressed (the 8.65 GB on Yelp's page is the whole package), 6,990,280 lines (`wc -l`).

## Is academic use in this course allowed?
Yes. The agreement covers use "solely for academic or non-commercial purposes" (intro) and "to develop an academic project as part of an ongoing course of study" (Section 1). Section 3 grants a licence to use, access and create derivative works for non-commercial use.

## Rules we follow
- Section 4A: the Data (especially reviews) is not publicly displayed. No data in the Git repository (private repo, `.gitignore`), and no review texts in slides or the report. Only aggregated tables and plots.
- Section 4E: statistics about the Data are disclosed only for academic purposes (report and course presentation).
- Sections 4B and 4D: no commercial use and no work on behalf of third parties. The "reputation teams" use case is a motivation, not a service.
- Section 5: the Data and derived files (samples, Parquet) belong to Yelp. We delete them when the course ends (cluster accounts are deleted on 31 Dec).
- Section 3: public presentations or publications of results must be submitted to Yelp for review (approval within 5 business days). Open question: does a class presentation count as public? Asked the professor.

## Open items
- Answer from the professor about Section 3.
- Per-user quota on the cluster (22 TB free; we need about 13 GB for JSON plus Parquet).
