# StreamVault Analytics Platform

A production-grade, end-to-end data engineering platform for e-commerce analytics. Built on a hybrid **Lambda architecture** that combines real-time stream processing for fraud detection with nightly batch transformations for business intelligence reporting.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Technology Stack](#technology-stack)
3. [Repository Structure](#repository-structure)
4. [Prerequisites](#prerequisites)
5. [Quick Start](#quick-start)
6. [Environment Variables](#environment-variables)
7. [Component Guide](#component-guide)
   - [Phase 1 — Data Ingestion](#phase-1--data-ingestion)
   - [Phase 2 — Stream Processing](#phase-2--stream-processing)
   - [Phase 3 — dbt Transformations](#phase-3--dbt-transformations)
   - [Phase 4 — Data Quality](#phase-4--data-quality)
   - [Phase 5 — Orchestration](#phase-5--orchestration)
8. [Service URLs](#service-urls)
9. [Running Individual Components](#running-individual-components)
10. [Data Model Reference](#data-model-reference)
11. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         EVENT GENERATION LAYER                          │
│   orders_producer.py   events_producer.py   inventory_producer.py       │
└────────────────────────────────┬────────────────────────────────────────┘
                                 │ JSON / Avro
                                 ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         MESSAGE BROKER (Kafka)                          │
│   sv.orders.raw (6p)   sv.user_events.raw (12p)   sv.inventory.raw (3p) │
│   sv.fraud.alerts (3p)          Schema Registry                         │
└────────────────────────────────┬────────────────────────────────────────┘
                                 │ Consumes
                                 ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    STREAM PROCESSING (Spark 3.5)                        │
│   orders_stream_job.py   events_stream_job.py   fraud_detection_job.py  │
└──────────────┬──────────────────────────────────────────────┬───────────┘
               │ JDBC Append                                  │ Parquet
               ▼                                              ▼
┌──────────────────────────┐                    ┌────────────────────────┐
│   PostgreSQL (raw schema) │                    │  MinIO Object Store    │
│   raw.orders              │                    │  streaming/order_metrics│
│   raw.user_events         │                    │  quality_reports/      │
│   raw.inventory_updates   │                    └────────────────────────┘
│   raw.session_metrics     │
│   raw.fraud_alerts        │
└──────────────┬────────────┘
               │ Reads
               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      DBT TRANSFORMATION LAYER                           │
│   Staging (views) → Intermediate (tables) → Marts (tables)              │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│               DATA QUALITY & ORCHESTRATION                              │
│   Great Expectations validation   Airflow DAGs   audit.pipeline_runs    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Technology Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| Messaging | Apache Kafka | 7.5.0 (Confluent) | Event streaming backbone |
| Schema Management | Confluent Schema Registry | 7.5.0 | Avro schema enforcement |
| Stream Processing | Apache Spark Structured Streaming | 3.5 (Bitnami) | Real-time compute |
| Data Warehouse | PostgreSQL | 15 | Raw, staging, intermediate, marts |
| Object Store | MinIO | latest | Parquet metrics + quality reports |
| Transformation | dbt-postgres | 1.7.x | ELT transformations |
| Data Quality | Great Expectations | custom runner | Expectation suites |
| Orchestration | Apache Airflow | 2.8.0 | DAG scheduling |
| Broker (Airflow) | Redis | 7.2 | Celery backend |
| Language | Python | 3.8+ | Producers, jobs, utilities |

---

## Repository Structure

```
streamvault/
├── docker-compose.yml              # All 9 services
├── .env.example                    # Copy to .env before starting
├── README.md
│
├── ingestion/
│   ├── init_db.sql                 # Creates all schemas + tables
│   ├── create_topics.py            # Creates 4 Kafka topics
│   ├── producers/
│   │   ├── orders_producer.py      # Synthetic order events → sv.orders.raw
│   │   ├── events_producer.py      # User session events → sv.user_events.raw
│   │   └── inventory_producer.py   # Stock updates → sv.inventory.raw
│   └── schemas/
│       ├── order_event.avsc        # Avro schema for orders
│       ├── user_event.avsc         # Avro schema for user events
│       ├── inventory_event.avsc    # Avro schema for inventory
│       └── register_schemas.py     # Registers all schemas with Schema Registry
│
├── streaming/
│   ├── jobs/
│   │   ├── orders_stream_job.py    # Enrichment + windowed aggregation
│   │   ├── events_stream_job.py    # Session metrics computation
│   │   └── fraud_detection_job.py  # 3 real-time fraud detection rules
│   └── utils/
│       ├── spark_session.py        # Reusable SparkSession factory
│       └── audit_logger.py         # Pipeline run audit logging
│
├── dbt_project/
│   ├── dbt_project.yml             # Project config with schema routing
│   ├── profiles.yml.example        # DB connection template
│   ├── macros/
│   │   ├── safe_divide.sql         # NULL-safe division macro
│   │   └── generate_surrogate_key.sql  # MD5 surrogate key macro
│   ├── models/
│   │   ├── staging/                # Views: light cleaning + renaming
│   │   ├── intermediate/           # Tables: joins + aggregations
│   │   └── marts/                  # Tables: business-ready analytics
│   └── tests/                      # Custom dbt tests
│
├── data_quality/
│   ├── expectations/
│   │   ├── raw_orders_suite.json   # Validates raw.orders
│   │   ├── raw_events_suite.json   # Validates raw.user_events
│   │   └── mart_orders_suite.json  # Validates marts.mart_daily_business_metrics
│   ├── checkpoints/
│   │   └── daily_checkpoint.yml
│   └── run_validation.py           # run_checkpoint() function
│
├── orchestration/
│   └── dags/
│       ├── streamvault_daily_dag.py  # Daily pipeline + KafkaTopicLagSensor
│       └── data_quality_dag.py       # 6-hourly quality checks
│
└── tests/
    ├── unit/
    │   ├── test_transformations.py
    │   └── test_fraud_logic.py
    └── integration/
        └── test_pipeline_e2e.py
```

---

## Prerequisites

| Requirement | Minimum Version |
|-------------|----------------|
| Docker Desktop | 4.x |
| Docker Compose | v2.x (`docker compose`) |
| RAM available to Docker | **8 GB** |
| Disk space | 10 GB free |
| Python (host, optional) | 3.8+ |

> **Windows users:** Use Git Bash or WSL2. Set `MSYS_NO_PATHCONV=1` before running `docker exec` commands with absolute paths.

---

## Quick Start

### 1. Clone and configure

```bash
git clone <repo-url>
cd streamvault
cp .env.example .env
```

### 2. Start all services

```bash
docker compose up -d
```

Wait ~60 seconds for all services to become healthy.

```bash
docker compose ps          # all should show "healthy" or "running"
```

### 3. Initialise Kafka topics

```bash
docker exec -it kafka bash -c "
  kafka-topics --bootstrap-server localhost:9092 --create \
    --topic sv.orders.raw --partitions 6 --replication-factor 1 \
    --config retention.ms=604800000
"
# Or use the Python script:
docker exec -it kafka python3 /opt/bitnami/spark/work-dir/ingestion/create_topics.py
```

### 4. Register Avro schemas

```bash
docker exec -it schema-registry \
  python3 /path/to/ingestion/schemas/register_schemas.py
```

### 5. Run dbt transformations

```bash
cd dbt_project
cp profiles.yml.example profiles.yml    # edit credentials if needed
dbt deps
dbt run --full-refresh
dbt test
```

### 6. Access UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8088 | admin / admin |
| Spark Master | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Kafka UI | http://localhost:8090 | — |

---

## Environment Variables

Copy `.env.example` to `.env`. The evaluator does this automatically before `docker compose up`.

```env
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=streamvault_db
POSTGRES_USER=sv_user
POSTGRES_PASSWORD=sv_pass

KAFKA_BOOTSTRAP_SERVERS=kafka:9092

MINIO_ENDPOINT=minio:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin

AIRFLOW_FERNET_KEY=<generate: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())">
```

> **Never commit `.env` to version control.** Only `.env.example` is committed.

---

## Component Guide

### Phase 1 — Data Ingestion

#### PostgreSQL Initialisation
`ingestion/init_db.sql` is mounted as a Docker init script and runs automatically on first `postgres` container start. It creates 5 schemas and all required tables.

```bash
# Verify tables exist
docker exec postgres psql -U sv_user -d streamvault_db \
  -c "SELECT table_schema, table_name FROM information_schema.tables
      WHERE table_schema IN ('raw','audit') ORDER BY 1,2;"
```

#### Kafka Topics

| Topic | Partitions | Retention |
|-------|-----------|-----------|
| `sv.orders.raw` | 6 | 7 days |
| `sv.user_events.raw` | 12 | 3 days |
| `sv.inventory.raw` | 3 | 7 days |
| `sv.fraud.alerts` | 3 | 30 days |

#### Event Producers

```bash
# Orders: 20 events/sec for 120 seconds, two regions
python ingestion/producers/orders_producer.py \
  --rate 20 --duration 120 --region north,south

# Events: default settings
python ingestion/producers/events_producer.py

# Inventory: default settings
python ingestion/producers/inventory_producer.py
```

All three expose importable functions used directly by the evaluator:

```python
from ingestion.producers.orders_producer    import generate_order_event
from ingestion.producers.events_producer    import generate_session_events
from ingestion.producers.inventory_producer import generate_inventory_event
```

---

### Phase 2 — Stream Processing

All Spark jobs are in `streaming/jobs/`. They share a common `SparkSession` factory and audit logger.

#### Jobs Summary

| Job | Consumes | Writes To | Key Output |
|-----|----------|-----------|------------|
| `orders_stream_job.py` | `sv.orders.raw` | `raw.orders` (JDBC) + MinIO Parquet | 5-min windowed order metrics |
| `events_stream_job.py` | `sv.user_events.raw` | `raw.session_metrics` (JDBC) | Session-level boolean flags |
| `fraud_detection_job.py` | `sv.orders.raw` | `raw.fraud_alerts` (JDBC) + `sv.fraud.alerts` (Kafka) | 3 real-time fraud rules |

#### Fraud Detection Rules

| Rule | Condition | Score Formula |
|------|-----------|--------------|
| `HIGH_VELOCITY` | User > 5 orders in 10-min sliding window | `min(1.0, order_count / 10.0)` |
| `DISCOUNT_ABUSE` | `discount_pct > 40` AND `net_order_value > 500` | `(discount_pct/100) * min(1.0, net_value/1000)` |
| `GEO_ANOMALY` | User in > 3 distinct regions in 60-min window | `min(1.0, distinct_regions / 5.0)` |

#### Running Spark Jobs

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/bitnami/spark/streaming/jobs/orders_stream_job.py
```

---

### Phase 3 — dbt Transformations

The dbt project follows a **Medallion Architecture**:

```
raw (PostgreSQL) → staging (views) → intermediate (tables) → marts (tables)
```

#### Medallion Layers

| Layer | Schema | Materialisation | Purpose |
|-------|--------|----------------|---------|
| Staging | `staging` | View | Type-cast, rename, filter corrupt rows |
| Intermediate | `intermediate` | Table | Joins, aggregations, business logic |
| Marts | `marts` | Table | Final analytical tables, ready to query |

#### Key Models

**Staging**
- `stg_orders` — renames `created_at→ordered_at`, computes `gross/net_order_value`, filters invalid records
- `stg_user_events` — renames `event_timestamp→occurred_at`, drops null sessions
- `stg_inventory` — adds boolean `is_inbound`
- `stg_fraud_alerts` — adds boolean `is_high_confidence` (score ≥ 0.7)

**Intermediate**
- `int_order_daily_summary` — daily revenue, cancellation rates, return rates by region
- `int_user_order_profile` — per-user aggregation with fraud history and `most_frequent_region`
- `int_product_inventory_status` — current stock = Σ(inbound) − Σ(outbound) per warehouse

**Marts**
- `mart_daily_business_metrics` — joins daily orders with fraud signal counts; `fraud_alert_rate`
- `mart_customer_segments` — classifies each user into 8 segments (VIP_ACTIVE → UNCLASSIFIED) and 3 risk labels
- `mart_inventory_alerts` — products needing restock (CRITICAL if stock=0, WARNING if 1–9)

#### Running dbt

```bash
cd dbt_project

dbt run --full-refresh          # build all models
dbt run --select staging        # build only staging layer
dbt run --select intermediate
dbt run --select marts
dbt test                        # run all 33 schema tests
```

#### Custom Macros

```sql
-- NULL-safe division (used in int_order_daily_summary)
{{ safe_divide('cancelled_orders', 'total_orders') }}

-- MD5 surrogate key
{{ generate_surrogate_key(['metric_date', 'region']) }}
```

---

### Phase 4 — Data Quality

#### Expectation Suites

| Suite | Target Table | Key Checks |
|-------|-------------|-----------|
| `raw_orders_suite` | `raw.orders` | null order_id, price 0.01–99999.99, valid status/region, ≥1000 rows |
| `raw_events_suite` | `raw.user_events` | null event_id/session_id, valid event_types |
| `mart_orders_suite` | `marts.mart_daily_business_metrics` | null metric_date, revenues ≥ 0, rates between 0–1 |

#### Using the Validation Runner

```python
from data_quality.run_validation import run_checkpoint

result = run_checkpoint(
    suite_name      = "raw_orders_suite",
    datasource_name = "streamvault_postgres",
    table_name      = "raw.orders",
)
print(result["success"])             # True / False
print(result["failed_expectations"]) # count
```

The function **never raises** on validation failure — all failures are captured in the returned dict.

#### Audit Logging

Every pipeline run writes to `audit.pipeline_runs`:

```python
from streaming.utils.audit_logger import (
    log_pipeline_start,
    log_pipeline_success,
    log_pipeline_failure,
)

run_id = log_pipeline_start("my_pipeline", date.today())
# ... do work ...
log_pipeline_success(run_id, records_processed=5000)
```

---

### Phase 5 — Orchestration

#### DAG: `streamvault_daily_pipeline`

Schedule: **`0 2 * * *`** (02:00 UTC daily)

```
wait_for_stream_catchup        ← KafkaTopicLagSensor (lag ≤ 1000)
        │
check_raw_data_availability    ← Raises AirflowSkipException if no data for yesterday
        │
run_dbt_staging
        │
run_dbt_intermediate
        │
run_dbt_marts
        │
run_dbt_tests
        │
validate_mart_quality          ← Fails DAG if mart expectations not met
        │
log_pipeline_completion
```

#### DAG: `streamvault_data_quality`

Schedule: **`0 */6 * * *`** (every 6 hours)

```
validate_raw_orders ──┐
                      ├──► generate_quality_report  (writes JSON → MinIO)
validate_raw_events ──┘
        │
alert_on_failure  (trigger_rule=ONE_FAILED → writes QUALITY_FAILURE to audit)
```

#### Custom Sensor: `KafkaTopicLagSensor`

Extends `BaseSensorOperator`. Uses `confluent_kafka` `AdminClient` + `Consumer` to calculate total consumer group lag across all partitions. Returns `True` when `lag ≤ max_lag_threshold`, `False` otherwise (keeps poking).

```python
wait_for_stream_catchup = KafkaTopicLagSensor(
    task_id           = "wait_for_stream_catchup",
    bootstrap_servers = "kafka:9092",
    consumer_group_id = "streamvault-orders-consumer",
    topic             = "sv.orders.raw",
    max_lag_threshold = 1000,
    poke_interval     = 60,
    timeout           = 3600,
)
```

---

## Service URLs

| Service | URL | Default Credentials |
|---------|-----|-------------------|
| Airflow Web UI | http://localhost:8088 | `admin` / `admin` |
| Spark Master UI | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kafka UI | http://localhost:8090 | — |
| Schema Registry | http://localhost:8081 | — |
| PostgreSQL | `localhost:5432` | `sv_user` / `sv_pass` |

---

## Running Individual Components

### Start producers

```bash
# Inside the repo root
pip install confluent-kafka faker psycopg2-binary

python ingestion/producers/orders_producer.py --rate 10 --duration 60
python ingestion/producers/events_producer.py
python ingestion/producers/inventory_producer.py
```

### Register Avro schemas

```bash
SCHEMA_REGISTRY_URL=http://localhost:8081 \
  python ingestion/schemas/register_schemas.py
```

### Verify schema registry

```bash
curl -s http://localhost:8081/subjects
# Expected: ["sv.inventory.raw-value","sv.orders.raw-value","sv.user_events.raw-value"]
```

### Run full dbt pipeline manually

```bash
cd dbt_project
dbt run --full-refresh && dbt test
```

### Run Great Expectations validation

```bash
POSTGRES_HOST=localhost python data_quality/run_validation.py
```

### Trigger Airflow DAG manually

```bash
docker exec -it streamvault_fixed_patched-airflow-scheduler-1 \
  airflow dags trigger streamvault_daily_pipeline
```

---

## Data Model Reference

### Raw Layer Tables

| Table | Primary Key | Description |
|-------|------------|-------------|
| `raw.orders` | `order_id` | Ingested order events from Kafka |
| `raw.user_events` | `event_id` | User behavioural events |
| `raw.inventory_updates` | `update_id` | Warehouse inventory deltas |
| `raw.session_metrics` | — | Computed session aggregations |
| `raw.fraud_alerts` | `alert_id` | Real-time fraud detections |
| `audit.pipeline_runs` | `run_id` (SERIAL) | Pipeline execution audit log |

### Customer Segment Logic

| Priority | Condition | Segment |
|----------|-----------|---------|
| 1 | revenue ≥ 10,000 AND last order ≤ 30 days | `VIP_ACTIVE` |
| 2 | revenue ≥ 10,000 AND last order > 30 days | `VIP_LAPSED` |
| 3 | orders ≥ 5 AND last order ≤ 60 days | `LOYAL_ACTIVE` |
| 4 | orders ≥ 5 AND last order > 60 days | `LOYAL_CHURNED` |
| 5 | orders between 2–4 | `REPEAT_BUYER` |
| 6 | 1 order AND last order ≤ 30 days | `NEW_CUSTOMER` |
| 7 | 1 order AND last order > 30 days | `ONE_TIME_LAPSED` |
| 8 | catch-all | `UNCLASSIFIED` |

---

## Troubleshooting

### Kafka / Docker networking
If Spark jobs can't connect to Kafka, ensure `KAFKA_BOOTSTRAP_SERVERS=kafka:9092` (internal Docker hostname). Never use `localhost:9092` from inside containers.

### dbt "relation does not exist"
Run `dbt run --select staging` first and confirm views appear in the `staging` schema:
```bash
docker exec postgres psql -U sv_user -d streamvault_db \
  -c "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema='staging';"
```

### Airflow DAG not appearing
Exec into the scheduler and verify parsing:
```bash
docker exec -it <airflow-scheduler-container> airflow dags list
```
A parse error in the DAG file will silently prevent it from loading.

### psycopg2 not found in Spark container
Install as root:
```bash
docker exec -u root spark-master pip install psycopg2-binary
docker exec -u root spark-worker pip install psycopg2-binary
```

### Great Expectations connection error
Connection string must use the internal Docker hostname:
```
postgresql+psycopg2://sv_user:sv_pass@postgres:5432/streamvault_db
```

### MinIO bucket does not exist
Create it before running Spark aggregation jobs:
```bash
docker exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
docker exec minio mc mb local/streamvault
```

---

## Submission Checklist

- [x] `docker compose up` starts all 9 services without errors
- [x] `init_db.sql` creates all 5 schemas and all required tables
- [x] 4 Kafka topics created with correct partitions and retention
- [x] All Avro schemas registered (`sv.orders.raw-value`, `sv.user_events.raw-value`, `sv.inventory.raw-value`)
- [x] `generate_order_event`, `generate_session_events`, `generate_inventory_event` importable and correct
- [x] All Spark functions importable (`parse_kafka_message`, `calculate_order_value`, `classify_order_size`, `compute_windowed_order_metrics`, `compute_session_metrics`, `detect_high_velocity`, `detect_discount_abuse`, `detect_geo_anomaly`)
- [x] `dbt run --full-refresh` completes: PASS=10
- [x] `dbt test` completes: PASS=33
- [x] All mandatory mart column names present and correct
- [x] `run_checkpoint()` importable and returns specified dict structure
- [x] `log_pipeline_start`, `log_pipeline_success`, `log_pipeline_failure` importable
- [x] Both Airflow DAGs import without errors; all task_ids match spec exactly
- [x] `KafkaTopicLagSensor.poke()` returns correct bool
- [x] `.env.example` committed (not `.env`)

---

*StreamVault Analytics Platform — Malla Charmi — Data Engineering Assessment*
