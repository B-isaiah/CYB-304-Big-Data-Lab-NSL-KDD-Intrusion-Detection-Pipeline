# CYB304 Big Data Lab Report

**Student:** Blessing Isaiah  
**Course:** CYB304 - Information and Big Data Security  
**Dataset:** NSL-KDD (Network Intrusion Detection)

---

## Table of Contents

1. [Task 1: Data Acquisition & Ingestion](#task-1-data-acquisition--ingestion)
2. [Task 2: Data Discovery](#task-2-data-discovery)
3. [Task 3: Big Data Analytics (Hadoop + Spark)](#task-3-big-data-analytics-hadoop--spark)
4. [Task 4: Enterprise Architecture Design](#task-4-enterprise-architecture-design)
5. [Task 5: ML and Dashboard with R / R Shiny](#task-5-ml-and-dashboard-with-r--r-shiny)
6. [Task 6: NoSQL Web App](#task-6-nosql-web-app)
7. [Task 7: Security Assessment](#task-7-security-assessment)
8. [Reflective Summary](#reflective-summary)

---

## Task 1: Data Acquisition & Ingestion

### Procedure

1. **Dataset selection**: Downloaded the NSL-KDD dataset from Kaggle (https://www.kaggle.com/datasets/hassan06/nslkdd). This dataset is a refined version of the original KDD'99 cup dataset, removing redundant records to produce a non-biased classification benchmark for network intrusion detection.

2. **Data inspection**: Ran a Python inspection script (`notebooks_or_scripts/inspect_dataset.py`) that parsed each CSV without headers, assigned the 43 standard NSL-KDD column names, and computed row counts, column counts, missing values, duplicates, and label distributions.

3. **HDFS ingestion**: Copied the training and test CSV files into the container's shared `/data/` volume, then used `hdfs dfs -put` to upload them to HDFS under `/user/root/nsl-kdd/raw/`. Verified with `hdfs dfs -ls` and `hdfs dfs -du -h`.

### Challenges Encountered

- **No header row**: The raw CSV files contain only data rows — column names had to be assigned programmatically from the known NSL-KDD schema (41 features + label + difficulty score). This is typical of benchmark datasets but requires careful mapping to avoid off-by-one errors.

- **Class imbalance**: The training set has 67,343 normal samples vs. 58,630 attack samples across 22 attack types. However, certain attack types are severely underrepresented (e.g., only a few dozen samples for some classes), which will affect ML model performance if not addressed.

- **Categorical features**: Three features (protocol_type, service, flag) are categorical with 3, 70, and 11 unique values respectively. These require encoding (one-hot or index-based) before they can be used in ML models.

- **Label granularity tradeoff**: The dataset provides 22-37 distinct attack type labels. A binary normal-vs-attack classification is simpler but discards information; multi-class classification is more informative but suffers from the severe class imbalance noted above.

- **Windows path issues with Docker**: The `hdfs dfs -put` command required wrapping in `sh -c` to prevent the host shell from expanding `/data` as a Windows filesystem path instead of the container's mount point.

### Key Findings from Inspection

| Metric | Training Set | Test Set |
|--------|-------------|----------|
| Rows | 125,973 | 22,544 |
| Columns | 43 | 43 |
| Size | 18.2 MB | 3.3 MB |
| Unique labels | 23 (normal + 22 attack types) | 38 (normal + 37 attack types) |
| Normal:Attack ratio | 1:0.87 | 1:1.32 |
| Missing values | 0 | 0 |
| Duplicate rows | 0 | 0 |

### Evidence
- `evidence/phase1/dataset_inspection.txt` — Full output of the inspection script showing row counts, column details, label distribution, and data quality checks.
- `evidence/phase1/hdfs_ingestion.txt` — HDFS directory listing and size verification after file upload.

---

## Task 2: Data Discovery

### Procedure
<!-- To be filled in Phase 2 -->

### Anomalies & Data Quality Issues
<!-- To be filled in Phase 2 -->

### Early-Stage Insights
<!-- To be filled in Phase 2 -->

---

## Task 3: Big Data Analytics Using Hadoop and Spark

### Procedure
<!-- To be filled in Phase 3 -->

### Narrow vs. Wide Transformation Cost Comparison
<!-- To be filled in Phase 3 -->

### In-Memory vs. Disk-Based Performance
<!-- To be filled in Phase 3 -->

### Broadcast Join Analysis
<!-- To be filled in Phase 3 -->

### Spark UI Evidence
<!-- To be filled in Phase 3 -->

---

## Task 4: Enterprise Architecture Design

<!-- To be filled in Phase 4 -->

---

## Task 5: ML and Dashboard with R / R Shiny

<!-- To be filled in Phase 5 -->

---

## Task 6: NoSQL Web App

<!-- To be filled in Phase 6 -->

---

## Task 7: Security Assessment

<!-- To be filled in Phase 7 -->

---

## Reflective Summary

<!-- To be filled in Phase 8 -->

---

## Evidence Index

| File | Caption |
|------|---------|
| `evidence/phase0/verification.txt` | Docker service status, UI reachability, MongoDB version, Spark worker count, HDFS DataNode count |
| `evidence/phase1/dataset_inspection.txt` | Full NSL-KDD dataset inspection — row/column counts, label distribution, data quality checks |
| `evidence/phase1/hdfs_ingestion.txt` | HDFS directory listing and file sizes after ingesting train/test CSVs |
| <!-- Phase 2 --> | |
| <!-- Phase 3 --> | |
| <!-- Phase 4 --> | |
| <!-- Phase 5 --> | |
| <!-- Phase 6 --> | |
| <!-- Phase 7 --> | |
