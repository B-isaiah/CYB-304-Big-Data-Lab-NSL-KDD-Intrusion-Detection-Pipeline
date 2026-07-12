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

1. Created a PySpark analytics script (`spark_jobs/analytics.py`) that performs:
   - A **narrow transformation** (filter + select) that operates per-partition without shuffling.
   - A **wide transformation** (groupBy + agg) that requires shuffling data across partitions.
   - A **cached vs. uncached performance comparison** running the same aggregation twice with and without `.cache()`.
   - A **join operation** with a small reference table (22 attack categories) to observe the join strategy.
   - **Query plan inspection** via `df._jdf.queryExecution().executedPlan().toString()`.

2. Submitted the script to the Spark cluster and captured timing in `evidence/phase3/analytics_output.txt`.

### Narrow vs. Wide Transformation Cost

| Transformation | Type | Time | Rows Out | Shuffle? |
|---------------|------|------|----------|----------|
| `filter(protocol_type='tcp').select(...)` | Narrow | 0.949s | 102,689 | No |
| `groupBy(protocol_type, label).agg(count, avg, stddev)` | Wide | 2.796s | 32 | Yes |

The wide transformation was approximately **2.9x slower** than the narrow one despite producing far fewer output rows (32 vs. 102,689). This is the "shuffle cost": `groupBy()` requires Spark to redistribute data across partitions so that rows with the same key land on the same machine. The data must be serialized, transferred over the network (or written to disk for local shuffles), and deserialized on the receiving end. A narrow transformation like `filter()` reads each partition independently and never moves data between partitions.

### In-Memory (Cached) vs. Disk-Based Performance

| Run | Condition | Time |
|-----|-----------|------|
| GroupBy #1 | No cache (read from HDFS) | 0.964s |
| GroupBy #2 | No cache (read from HDFS again) | 0.791s |
| GroupBy #1 | With `.cache()` (includes cache population) | 0.530s |
| GroupBy #2 | With `.cache()` (data already in memory) | 0.658s |
| **Speedup** | Cached vs. uncached (second run) | **1.2x** |

The caching speedup was modest (1.2x) because the NSL-KDD dataset is small (18 MB). For this dataset, the overhead of serializing data into Spark's in-memory format (`StorageLevel(disk, memory, deserialized, 1 replicas)`) offsets much of the benefit. In a production scenario with datasets in the GB/TB range, the speedup from caching would be dramatically larger because re-reading from distributed storage (HDFS) would dominate the runtime.

### Join Strategy Analysis

The join paired the 125,973-row main DataFrame with a 22-row reference table mapping attack types to their category (DoS, Probe, R2L, U2R, normal).

**Spark's chosen strategy: SortMergeJoin** (not broadcast join).

```
SortMergeJoin [label#41], [label#8723], LeftOuter
:- Sort [label#41 ASC NULLS FIRST]
:  +- Exchange hashpartitioning(label#41, 200)
:     +- InMemoryTableScan ...
+- Sort [label#8723 ASC NULLS FIRST]
   +- Exchange hashpartitioning(label#8723, 200)
      +- Scan ExistingRDD[label#8723,attack_category#8724]
```

Despite the reference table being only 22 rows (well below the default 10 MB broadcast threshold), Spark's **Adaptive Query Execution (AQE)** chose SortMergeJoin over BroadcastHashJoin. This happened because:
1. The reference DataFrame was created from an in-memory list (`spark.createDataFrame`), which produces a `Scan ExistingRDD` node without accurate size statistics.
2. AQE makes cost-based decisions at runtime — without reliable statistics on the small table, it defaults to the safer SortMergeJoin strategy.
3. In a production pipeline, a `/*+ BROADCAST(t) */` hint or explicitly setting `spark.sql.autoBroadcastJoinThreshold` to a larger value would force a broadcast join, eliminating the shuffle entirely for the small table.

### Spark UI Evidence

The Spark application registered and executed on the cluster (app ID `app-20260712120438-0005`). Since the Spark application UI (port 4040) is ephemeral and terminates with the application, the query plan and timing output were captured via the script itself. The Spark Master UI at `http://localhost:8080` confirms the worker registered and jobs executed successfully.

---

## Task 4: Enterprise Architecture Design

### Architecture Overview

The architecture follows a layered pipeline design: **Data Sources → Ingestion → Storage → Processing → Analytics → Visualization**, with a NoSQL-backed web app and a cross-cutting security layer. The full architecture diagram is in `docs/architecture.md` (Mermaid syntax).

### Diagram Summary

```mermaid
flowchart LR
    A1["NSL-KDD Dataset"] --> B1["Python Script"] --> B2["hdfs dfs -put"] --> C1["HDFS"]
    C1 --> D1["Apache Spark"] --> D2["PySpark Jobs"]
    D2 --> E1["R / R Shiny"] --> E2["Dashboard"]
    D2 --> F1["MongoDB"] --> F2["Web App"]
```

### Key Design Decisions

- **Open-source stack** (Hadoop, Spark, MongoDB, R) — zero licensing cost, which is critical for a university lab or a startup POC.
- **Single-node pseudo-distributed** mode — proves the pipeline end-to-end without requiring a multi-node cluster. All distributed concepts (shuffle, HDFS replication, Spark partitioning) still apply because the software operates in distributed mode even on one machine.
- **CSV format** for storage — simple and human-readable for a 18 MB dataset. In production, Parquet/ORC with compression would be used.
- **MongoDB for Task 6** — chosen for its flexible document model, which fits the semi-structured analytics output. No complex joins or schema migrations needed.

### Cost Tradeoff Summary

| Aspect | Lab (Implemented) | Enterprise Alternative | Rationale |
|--------|------------------|----------------------|-----------|
| Compute | Docker on laptop | Cloud VMs or bare-metal | Lab needs minimal resources |
| Storage | Local volumes | Cloud object store + HDFS | Local is free; cloud scales |
| Processing | Spark standalone | YARN / K8s | Standalone is simpler for 1-node |
| Database | MongoDB single | Replica set + sharding | Single node proves the schema |

---

## Task 5: ML and Dashboard with R / R Shiny

### Procedure

1. **Data export**: Used PySpark to add a binary `is_attack` column (0=normal, 1=attack) to both training and test sets, then exported as single CSV files to `/data/processed/` for R access.

2. **Model training**: Built a Random Forest classifier (100 trees, mtry=6) in R using the `randomForest` package, trained on 30,000 samples from the NSL-KDD training set. The model was saved as `data/processed/rf_model.rds`.

3. **Model evaluation**: Tested on the full 22,544-row test set — computed confusion matrix, accuracy, precision, recall, and F1 score.

4. **Shiny dashboard**: Built an R Shiny app (`r_shiny_app/app.R`) with four tabs:
   - **Confusion Matrix** — heatmap of predicted vs. actual classifications
   - **Feature Importance** — bar plot of the top 15 features by MeanDecreaseGini
   - **Predictions** — table showing 20 sample predictions with correctness indicators
   - **Label Distribution** — bar chart of class balance in the training set

5. **Deployment**: The Shiny app runs in a Docker container (port 3838) based on `rocker/shiny:4.4` with required R packages.

### Model Performance

| Metric | Value |
|--------|-------|
| Accuracy | 77.93% |
| Precision | 96.83% |
| Recall | 63.30% |
| F1 Score | 0.766 |

```
Confusion Matrix:
          Reference
Predicted    0     1
       0  9445  4710
       1   266  8123
```

- **High precision (96.8%)**: When the model predicts "attack," it is very likely correct. This means few false alarms.
- **Moderate recall (63.3%)**: The model misses about 37% of actual attacks. This is partly due to the class imbalance in the training data and the 30,000-sample training subset (some rare attacks had too few examples to learn from).
- **Top features**: `src_bytes`, `dst_bytes`, `same_srv_rate`, `dst_host_same_srv_rate`, and `logged_in` were the most important predictors, consistent with known NSL-KDD feature relevance.

### Dashboard

The R Shiny dashboard is accessible at `http://localhost:3838` and provides interactive exploration of model results, feature importances, and data distributions.

---

## Task 6: NoSQL Web App

### Procedure

1. **MongoDB schema design**: Created three collections in MongoDB (`bigdata` database):
   - `analytics` — Attack category aggregation results (category, count, percentage)
   - `samples` — 100 sample records from the test set with full feature details
   - `metadata` — Dataset overview information (name, sample count, class count)

2. **Data loading**: Wrote `nosql_app/load_mongodb.py` to read the processed NSL-KDD CSV, compute category-level statistics, and insert them into MongoDB via `pymongo`.

3. **Web app**: Built a Flask web app (`nosql_app/app.py`) with three pages:
   - **Home** — Dataset overview card + attack category distribution table
   - **Attack Categories** — Detailed breakdown by category
   - **Sample Records** — First 50 test records with label, protocol, service, flag, and byte counts
   - **JSON API** — `/api/categories` returns the analytics data as JSON

4. **Deployment**: The Flask app runs in a Docker container connected to the `bigdata-net` network, with a mapped port of 5001.

### Data Model

```javascript
// analytics collection
{
  "category": "DoS",       // normal, DoS, Probe, R2L, U2R
  "count": 5734,           // number of test samples
  "percentage": 25.43      // percentage of total test set
}

// samples collection
{
  "duration": 0,
  "protocol_type": "tcp",
  "service": "ftp_data",
  "flag": "SF",
  "src_bytes": 491,
  "dst_bytes": 0,
  "label": "normal",
  "is_attack": 0,
  "difficulty": 20
}
```

### Why NoSQL?

MongoDB's document model fit this use case well because:
- **Schema flexibility**: Each collection can have a different structure without migrations. The analytics data has different fields than the sample records.
- **Scalability**: MongoDB's sharding would allow distributing the NSL-KDD data across multiple nodes as the dataset grows. The document model also handles the semi-structured nature of network logs (variable-length fields, nested connection metadata) better than a rigid relational schema.
- **Development speed**: No JOINs, no migrations — just insert and query. The Flask app was straightforward to write with `pymongo`.

### Web App Access

The NoSQL-backed web app is accessible at `http://localhost:5001`.

---

## Task 7: Security Assessment

### Procedure

1. **Identified risks**: Assessed each pipeline stage (acquisition, storage, processing, database, web app) for security vulnerabilities — risks include unauthenticated HDFS, Spark job injection, plaintext MongoDB, and exposed web endpoints.

2. **Full assessment documented**: Wrote `docs/security_assessment.md` covering risk/severity/mitigation for each stage, encryption strategy (data at rest + in transit), and compliance considerations (data minimization, access logging, model governance).

3. **Applied security control — MongoDB authentication**: Enabled MongoDB `--auth`:
   - Created an admin user (`admin` / `SecurePass123!`) with root role on the `admin` database.
   - Updated `docker-compose.yml` to pass `command: mongod --auth`.
   - Updated `nosql_app/app.py` and `nosql_app/load_mongodb.py` to connect with credentials.
   - Restarted MongoDB and the Flask app, then verified that unauthenticated connections are rejected.

### Verification

```
$ mongosh mongodb://localhost:27017/bigdata --eval "db.analytics.countDocuments()"
MongoServerError: Command aggregate requires authentication
```

The unauthenticated connection is blocked. The Flask web app continues to function correctly with authenticated credentials at `http://localhost:5001`.

### Risk Summary (Top 3)

| Risk | Severity | Affected Stage | Mitigation Applied |
|------|----------|---------------|-------------------|
| Unauthenticated MongoDB | High | NoSQL Database | MongoDB `--auth` with admin credentials |
| Unauthenticated Spark master | High | Processing | Network restriction (not exp., but documented) |
| Plaintext data in transit | Medium | All stages | TLS configuration documented in assessment |

---

## Reflective Summary

This lab demonstrated a complete big data pipeline on a single machine using Docker containers, processing the NSL-KDD network intrusion dataset through acquisition, distributed storage, batch analytics, machine learning, and interactive visualization.

**Key achievements:**

- **End-to-end pipeline integration**: All 7 tasks connect into a coherent workflow — HDFS feeds Spark, Spark exports CSVs for R, R trains a model served by Shiny, and the same data populates a MongoDB-backed Flask web app. The architecture is reproducible and self-documenting via `docker-compose.yml`.

- **Distributed computing concepts in practice**: The Spark analytics section concretely demonstrated narrow vs. wide transformation costs (2.9x slowdown due to shuffle), caching behavior (1.2x speedup on small data), and query plan analysis (SortMergeJoin vs. BroadcastJoin selection by AQE).

- **Practical ML deployment**: The Random Forest model (77.9% accuracy, 96.8% precision) showed what is achievable with a 30K-sample subset on a laptop. The Shiny dashboard made the results accessible without requiring Python/ML expertise.

- **Applied security**: Rather than just documenting risks, a real security control (MongoDB authentication) was implemented and verified, demonstrating how to move from "development mode" toward a production-ready posture.

**Limitations and future work:**

- The pseudo-distributed setup cannot demonstrate true horizontal scaling, HDFS rack awareness, or network-level partitioning effects that would appear on a multi-node cluster.
- The ML model was limited to binary classification; a multi-class model with oversampling and hyperparameter tuning would yield richer results but required more training data and time.
- Security hardening (TLS everywhere, HDFS permissions, Spark auth, web app login) was documented but only partially implemented due to lab scope constraints.
- A cloud deployment (AWS EMR + S3 + DocumentDB) would demonstrate the enterprise-ready version of this same architecture with auto-scaling, managed security, and cost optimization.

---

## Evidence Index

| File | Caption |
|------|---------|
| `evidence/phase0/verification.txt` | Docker service status, UI reachability, MongoDB version, Spark worker count, HDFS DataNode count |
| `evidence/phase1/dataset_inspection.txt` | Full NSL-KDD dataset inspection — row/column counts, label distribution, data quality checks |
| `evidence/phase1/hdfs_ingestion.txt` | HDFS directory listing and file sizes after ingesting train/test CSVs |
| `evidence/phase2/spark_data_discovery.txt` | PySpark data discovery — schema, summary stats, label distribution, anomalies |
| `evidence/phase3/analytics_output.txt` | PySpark analytics — narrow vs wide timing, cached vs uncached, join plan, attack category aggregation |
| `evidence/phase3/spark_ui.txt` | Spark UI and Master status captured during job execution |
| `docs/architecture.md` | Enterprise architecture diagram (Mermaid) with cost tradeoff discussion |
| `evidence/phase5/shiny_app_response.txt` | R Shiny dashboard HTTP response confirming the app is live |
| `evidence/phase6/webapp_response.html` | NoSQL web app HTML pages — home, categories, and sample records |
| `docs/security_assessment.md` | Full security risk assessment across all pipeline stages |
| `evidence/phase7/mongodb_auth.txt` | MongoDB authentication verification — unauthenticated access rejected, auth loader + web app working |
