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

1. Created a PySpark script (`spark_jobs/data_discovery.py`) that reads the NSL-KDD training CSV from HDFS using a predefined schema with all 43 columns typed appropriately (41 numeric features + string label + integer difficulty score).

2. Submitted the script to the Spark cluster via `spark-submit` with 1 GB driver/executor memory.

3. The script performed:
   - **Schema inspection** via `df.printSchema()` to confirm all 43 columns were correctly typed.
   - **Summary statistics** via `df.describe()` on all numeric features to capture count, mean, stddev, min, and max.
   - **Data sampling** via `df.show(5)` and `.sample()` to inspect raw row content.
   - **Label distribution** via `df.groupBy("label").count()` to identify class frequencies.
   - **Categorical feature distributions** for protocol_type, service, and flag.
   - **Null value detection** via aggregation of `isNull()` checks across all columns.
   - **Outlier analysis** via `approxQuantile()` on src_bytes.

### Anomalies & Data Quality Issues

**1. Near-zero variance features.** Several features are effectively constant or near-constant across all 125,973 rows:

| Feature | Min | Max | StdDev |
|---------|-----|-----|--------|
| `num_outbound_cmds` | 0 | 0 | 0.0000 |
| `is_host_login` | 0 | 1 | 0.0028 |
| `urgent` | 0 | 3 | 0.0144 |
| `num_shells` | 0 | 2 | 0.0222 |

These features contribute negligible information to a classification model and may need to be dropped or investigated further.

**2. Extreme outliers in src_bytes.** The source bytes feature shows severe right-skew:
- P25 = 0, P50 = 44, P75 = 266
- P99 = 1,379,963,888 (over 1.3 billion)
- This range spans 9 orders of magnitude, suggesting a small number of extreme outliers that may represent data collection anomalies or genuinely massive transfers.

**3. Severe class imbalance.** The training set contains 23 distinct labels, but 12 attack types have fewer than 100 samples, and several (spy=2, perl=3, phf=4) have fewer than 5:

| Label | Count | Label | Count |
|-------|-------|-------|-------|
| normal | 67,343 | spy | 2 |
| neptune | 41,214 | perl | 3 |
| satan | 3,633 | phf | 4 |
| (remaining 20 types) | 7-890 | multihop | 7 |

This imbalance means any multi-class model will struggle to learn the rare classes. A binary normal-vs-attack approach, or stratified sampling/oversampling of rare classes, will be necessary.

**4. No missing values.** All columns have 125,973 non-null entries — the dataset is clean in terms of completeness.

### Early-Stage Insights

- The dataset is surprisingly clean (no nulls) but has feature engineering challenges: three categorical features need encoding, several features have near-zero variance, and src_bytes has extreme outliers.
- The class imbalance makes multi-class classification infeasible without mitigation — binary classification (normal vs. attack) or grouping attacks into broader categories (DoS, Probe, R2L, U2R) will be a practical choice for the ML model in Task 5.
- The 43-column schema loaded correctly from HDFS via Spark, confirming that the ingestion pipeline (Phase 1) and the discovery pipeline (Phase 2) are properly connected.
- Categorical features have reasonable cardinality: protocol_type (3), flag (11), service (70). One-hot encoding is feasible without excessive dimensionality.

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
| `evidence/phase2/spark_data_discovery.txt` | PySpark data discovery — schema, summary stats, label distribution, anomalies |
| <!-- Phase 3 --> | |
| <!-- Phase 4 --> | |
| <!-- Phase 5 --> | |
| <!-- Phase 6 --> | |
| <!-- Phase 7 --> | |
