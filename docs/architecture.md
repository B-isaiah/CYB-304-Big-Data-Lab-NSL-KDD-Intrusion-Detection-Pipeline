# Enterprise Big Data Architecture

## Overview

This document presents the enterprise Big Data architecture designed for the CYB304 lab project — a batch analytics pipeline processing the NSL-KDD network intrusion dataset through ingestion, storage, distributed processing, machine learning, visualization, and NoSQL-backed web access.

## Architecture Diagram (Mermaid)

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        A1["NSL-KDD Dataset<br/>(Kaggle)"]
    end

    subgraph Ingestion["Ingestion Layer"]
        B1["Python Script<br/>(inspect_dataset.py)"]
        B2["HDFS File Upload<br/>(hdfs dfs -put)"]
    end

    subgraph Storage["Distributed Storage"]
        C1["HDFS<br/>NameNode + DataNode<br/>hdfs://namenode:8020"]
    end

    subgraph Processing["Batch Processing Layer"]
        D1["Apache Spark<br/>Standalone Cluster<br/>Master + Worker"]
        D2["PySpark Jobs<br/>- Data Discovery<br/>- Analytics<br/>(filter, groupBy, join)"]
    end

    subgraph ML["ML & Visualization"]
        E1["R / R Shiny<br/>Classification Model<br/>(randomForest/caret)"]
        E2["Interactive Dashboard<br/>(R Shiny App)"]
    end

    subgraph NoSQL["NoSQL & Web"]
        F1["MongoDB<br/>Document Store"]
        F2["Python Flask / Node.js<br/>Web App"]
    end

    subgraph Security["Security Layer"]
        G1["HDFS Permissions<br/>(RBAC)"]
        G2["MongoDB Auth/Roles"]
        G3["Encryption<br/>(at rest + in transit)"]
    end

    A1 --> B1 --> B2 --> C1
    C1 --> D1 --> D2
    D2 --> E1 --> E2
    D2 --> F1 --> F2
    G1 -.-> C1
    G2 -.-> F1
    G3 -.-> C1
    G3 -.-> D1
```

## What Was Actually Built (Lab Scope)

| Layer | Technology | What It Does |
|-------|-----------|-------------|
| **Sources** | NSL-KDD CSV files | Network intrusion data (125K training rows, 43 columns) |
| **Ingestion** | Python + `hdfs dfs -put` | Validates and loads raw data into HDFS |
| **Storage** | HDFS (single-node, replication=1) | Distributed file storage for raw and processed data |
| **Processing** | Apache Spark 3.5.3 (standalone) | PySpark batch jobs: discovery, filtering, aggregation, join |
| **Analytics** | Spark SQL transformations | Narrow (filter), wide (groupBy), join with category lookup |
| **ML** | R + R Shiny | Classification model (normal vs. attack) with interactive dashboard |
| **NoSQL** | MongoDB 7.0 | Document store for processed analytics results |
| **Web** | Flask/Express web app | Queries MongoDB and displays results |
| **Security** | HDFS perms, MongoDB auth, encryption concepts | Access control, encryption, compliance writeup |

## Enterprise vs. Lab: What Would Change

### Full-Scale Enterprise Additions

- **Ingestion**: Replace direct file upload with **Apache Kafka** for real-time ingestion and **Apache NiFi** or **Flume** for batch file collection from distributed sources.
- **Storage**: Use **cloud object storage** (AWS S3 / Azure Blob / GCP Cloud Storage) as the primary data lake, with HDFS for hot data. Implement **data partitioning** (by date, region, sensor ID) for query pruning.
- **Processing**: Replace Spark standalone with **YARN** or **Kubernetes** for resource management. Use **Spark Streaming** or **Flink** for real-time processing alongside batch.
- **Scheduling**: Add **Apache Airflow** or **Oozie** for workflow orchestration and dependency management.
- **Monitoring**: Add **Grafana + Prometheus** for cluster monitoring, **Spark History Server** for job debugging.
- **Governance**: Add **Apache Atlas** or **DataHub** for data cataloging and lineage tracking.

### Cost / Tradeoff Discussion

| Decision | Lab Choice | Enterprise Alternative | Tradeoff |
|----------|-----------|----------------------|----------|
| **Storage** | HDFS on local disk | Cloud storage (S3/ADLS/GCS) | HDFS is free but requires hardware management. Cloud storage scales infinitely with pay-per-GB pricing. For datasets < 1 TB, HDFS is cost-effective; beyond that, cloud object storage with lifecycle policies wins. |
| **Processing** | Spark standalone | YARN / K8s / Spark on K8s | Standalone is simplest to set up. YARN provides better multi-tenant resource sharing. K8s offers containerization benefits. For a dedicated single-team pipeline, standalone is fine. |
| **Cluster** | Single-node Docker | Multi-node cluster (on-prem or cloud) | Single-node proves the concept but doesn't demonstrate true distributed performance. A 3-5 node cluster would show linear scaling for wide transformations. |
| **ML** | R Shiny local | SageMaker / MLflow / Databricks | R Shiny is adequate for a lab dashboard. Enterprise would use a managed ML platform for experiment tracking, model registry, and auto-scaling inference endpoints. |
| **NoSQL** | MongoDB single replica | MongoDB replica set + sharding | Single instance proves the data model. Production requires replication (HA) and sharding (horizontal scaling). |
| **Security** | Basic permissions + encryption concepts | Kerberos, Apache Ranger, TLS everywhere, HSM | Lab implements the concepts; enterprise would deploy full IAM with audit logging and hardware security modules for key management. |

## Scaling Strategy

If this pipeline needed to handle 100x more data:

1. **Horizontal scaling first**: Add more Spark worker nodes before scaling vertically (bigger machines). Spark's architecture is designed for horizontal scaling.
2. **Partition data**: Partition raw data by date in HDFS/S3 so queries can prune irrelevant partitions.
3. **Optimize storage format**: Switch from CSV to **Parquet** with snappy compression. This reduces storage by ~75% and enables predicate pushdown and column pruning.
4. **Increase replication**: Move from replication=1 to replication=3 for fault tolerance.
5. **Add a data warehouse layer**: Use **Apache Hive** or **Presto/Trino** for SQL-based ad-hoc queries on top of the data lake.

## Diagram Files

- `docs/architecture.md` — This file (Mermaid source)
- A rendered version can be generated using any Mermaid renderer (e.g., `mermaid-cli`, VS Code Mermaid extension, or online at https://mermaid.live)
