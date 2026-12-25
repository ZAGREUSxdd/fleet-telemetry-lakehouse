# 🚚 Fleet Telemetry Lakehouse

![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)

> An end-to-end **Medallion Lakehouse** pipeline (`Bronze → Silver → Gold`) that ingests, cleans, validates, and aggregates delivery fleet GPS and vehicle telemetry—built for resilience, idempotency, and automated data quality.

---

## 🏗️ Architecture

```text
[Telemetry Generator] ──▶ [Apache Kafka: fleet.telemetry.raw]
                                  │
                     ┌────────────┴────────────┐
                     ▼                         ▼
         [Spark Stream → Bronze]     [Dead-Letter Topic]
         (Raw JSON + event_date)     (Malformed JSON/schema)
                     │
                     ▼
        [Spark Batch → Silver]
        (Deduplicated by event_id,
         range-filtered, typed schema)
                     │
                     ▼
       [Soda Core Quality Gate]
       (Null, duplicate & range checks)
                     │
                     ▼
         [Spark Batch → Gold]
         (Daily vehicle health,
          distance & delay metrics)
                     │
                     ▼
        [Apache Airflow DAG]
        (Scheduled runs + idempotent
         backfills via logical date)
```

---

## ✨ Key Engineering Features

| Feature | Description |
| :--- | :--- |
| **Fault-Tolerant Ingestion** | Simulates 5 delivery vehicles (`VEH-101` to `VEH-105`) emitting GPS, speed, engine temp, fuel %, and delay metrics. Injects **~12% late-arriving events** and **~8% corrupt JSON** isolated in `fleet.telemetry.dlq`. |
| **Immutable Bronze Layer** | Spark Structured Streaming persists raw JSON alongside Kafka and ingestion timestamps in date-partitioned Parquet (`event_date=YYYY-MM-DD`). |
| **Idempotent Silver & Gold** | Every batch job accepts `--target-date YYYY-MM-DD` and overwrites only that partition after deduplicating by `event_id`—making retries and backfills safe. |
| **Automated Quality Gate** | Soda Core validates Silver (`row_count > 0`, zero null/duplicate IDs, valid physical ranges) as a circuit breaker before Gold aggregation runs. |
| **Docker-Optimized Spark** | Pre-configured with `local[2]`, `2g` driver memory, and fail-fast S3A timeouts for reliable local execution. |

---

## 🛠️ Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Streaming** | Apache Kafka & Zookeeper |
| **Processing** | Apache Spark 3.5.3 (PySpark via `spark-submit`) |
| **Storage** | RustFS (S3-compatible object storage, Parquet) |
| **Data Quality** | Soda Core (`soda-core-spark-df`) |
| **Orchestration** | Apache Airflow 2.10.4 |
| **Infrastructure** | Docker Compose |

---

## 📂 Project Structure

```text
fleet-telemetry-lakehouse/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── produce_telemetry.py
├── spark_jobs/
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   ├── run_soda_check.py
│   └── gold_aggregates.py
├── soda/
│   ├── configuration.yml
│   └── checks.yml
└── dags/
    └── fleet_lakehouse_dag.py
```

---

## 🚀 Quick Start

### Prerequisites
- **Docker Desktop** (recommended: **12–16 GB RAM** allocated)
- **Git**

### 1. Clone & Configure
```powershell
git clone https://github.com/ZAGREUSxdd/fleet-telemetry-lakehouse.git
cd fleet-telemetry-lakehouse
cp .env.example .env
```

### 2. Start the Platform
```powershell
docker compose up -d --build
```

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Object Storage (RustFS)** | `http://localhost:9001` | `minioadmin` / `minioadmin123` |
| **Airflow UI** | `http://localhost:8080` | `admin` / `admin` |

### 3. Verify Live Telemetry
```powershell
docker compose logs --tail=15 generator
```

### 4. Run the Pipeline Manually (PowerShell)
```powershell
$TODAY = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd")

# 1. Bronze: Kafka → Object Storage
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/bronze_ingest.py --batch-seconds 15

# 2. Silver: Clean, Filter & Deduplicate
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/silver_transform.py --target-date $TODAY

# 3. Quality Gate: Soda Core Checks
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/run_soda_check.py --target-date $TODAY

# 4. Gold: Daily Vehicle & Route Metrics
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/gold_aggregates.py --target-date $TODAY
```

### 5. Clean Up
```powershell
docker compose down -v
```
