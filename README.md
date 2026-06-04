# StreamVault Analytics Platform

A production-grade data engineering backend for an e-commerce analytics platform using **Kafka**, **Spark Structured Streaming**, **dbt**, **Great Expectations**, and **Apache Airflow**.

---

## Architecture Overview

```
[Event Simulators] ──► [Kafka Topics] ──► [Spark Structured Streaming]
                                                      │
                                         [Raw Layer: PostgreSQL / MinIO]
                                                      │
                                              [dbt Transformations]
                                                      │
                                    [Staging → Intermediate → Mart Layer]
                                                      │
                                       [Great Expectations Validation]
                                                      │
                                          [Airflow DAG Orchestration]
```

---

## Quick Start

### 1. Prerequisites

- Docker Desktop >= 24.0
- Docker Compose >= 2.20
- At least 8 GB RAM allocated to Docker
- Python 3.10+ (for local development only)

### 2. Clone and Configure

```bash
git clone <repo-url>
cd streamvault
cp .env.example .env
```

Generate the Airflow Fernet key and update `.env`:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Copy the output into AIRFLOW_FERNET_KEY in .env
```

### 3. Start All Services

```bash
docker compose up -d
```

This starts **9 services**: zookeeper, kafka, schema-registry, postgres, minio, spark-master, spark-worker, redis, airflow-webserver, airflow-scheduler, airflow-worker, airflow-init.

Wait ~2 minutes for all health checks to pass:

```bash
docker compose ps  # All should show "healthy"
```

### 4. Initialise Kafka Topics

```bash
docker compose exec kafka python /opt/streamvault/ingestion/create_topics.py
```

Or from your local machine (with `confluent-kafka` installed):

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python ingestion/create_topics.py
```

### 5. Register Avro Schemas

```bash
SCHEMA_REGISTRY_URL=http://localhost:8081 python ingestion/schemas/register_schemas.py
```

### 6. Start Event Producers

```bash
# Orders (in separate terminal)
python ingestion/producers/orders_producer.py --rate 20 --duration 300

# User events (in separate terminal)
python ingestion/producers/events_producer.py --rate 10 --duration 300

# Inventory updates (in separate terminal)
python ingestion/producers/inventory_producer.py --rate 5 --duration 300
```

### 7. Start Spark Streaming Jobs

```bash
# Submit orders stream job
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/bitnami/spark/streaming/jobs/orders_stream_job.py

# Submit fraud detection job
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/bitnami/spark/streaming/jobs/fraud_detection_job.py
```

### 8. Run dbt Transformations

```bash
cd dbt_project
cp profiles.yml.example profiles.yml  # Update credentials if needed

dbt run --select staging
dbt run --select intermediate
dbt run --select marts
dbt test
```

### 9. Run Data Quality Checks

```bash
python data_quality/run_validation.py raw_orders_suite raw.orders
python data_quality/run_validation.py mart_orders_suite marts.mart_daily_business_metrics
```

### 10. Access Airflow

Open http://localhost:8082 and log in with:
- Username: `admin`
- Password: `admin`

Enable and trigger the DAGs:
- `streamvault_daily_pipeline` — runs daily at 02:00 UTC
- `streamvault_data_quality` — runs every 6 hours

---

## Service URLs

| Service              | URL                        | Credentials          |
|----------------------|----------------------------|----------------------|
| Airflow UI           | http://localhost:8082       | admin / admin        |
| Spark Master UI      | http://localhost:8080       | —                    |
| MinIO Console        | http://localhost:9001       | minioadmin / minioadmin |
| Schema Registry      | http://localhost:8081       | —                    |
| PostgreSQL           | localhost:5432             | sv_user / sv_pass    |

---

## Repository Structure

```
streamvault/
├── docker-compose.yml
├── .env.example
├── requirements.txt
├── README.md
│
├── ingestion/
│   ├── init_db.sql                    # PostgreSQL schema initialisation
│   ├── create_topics.py               # Kafka topic creation
│   ├── producers/
│   │   ├── orders_producer.py         # Synthetic order event generator
│   │   ├── events_producer.py         # User behavioural event generator
│   │   └── inventory_producer.py      # Inventory update generator
│   └── schemas/
│       ├── order_event.avsc           # Avro schema for orders
│       ├── user_event.avsc            # Avro schema for user events
│       ├── inventory_event.avsc       # Avro schema for inventory
│       ├── order_event.json           # JSON schema for orders
│       ├── user_event.json            # JSON schema for user events
│       ├── inventory_event.json       # JSON schema for inventory
│       └── register_schemas.py        # Schema Registry registration script
│
├── streaming/
│   ├── jobs/
│   │   ├── orders_stream_job.py       # Orders Spark streaming job
│   │   ├── events_stream_job.py       # User events Spark streaming job
│   │   └── fraud_detection_job.py     # Real-time fraud detection job
│   └── utils/
│       ├── spark_session.py           # SparkSession factory
│       └── audit_logger.py            # Pipeline audit logging utility
│
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml.example
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_user_events.sql
│   │   │   ├── stg_inventory.sql
│   │   │   ├── stg_fraud_alerts.sql
│   │   │   └── schema.yml
│   │   ├── intermediate/
│   │   │   ├── int_order_daily_summary.sql
│   │   │   ├── int_user_order_profile.sql
│   │   │   ├── int_product_inventory_status.sql
│   │   │   └── schema.yml
│   │   └── marts/
│   │       ├── mart_daily_business_metrics.sql
│   │       ├── mart_customer_segments.sql
│   │       ├── mart_inventory_alerts.sql
│   │       └── schema.yml
│   ├── macros/
│   │   ├── generate_surrogate_key.sql
│   │   └── safe_divide.sql
│   └── tests/
│
├── data_quality/
│   ├── run_validation.py              # GE validation runner
│   ├── expectations/
│   │   ├── raw_orders_suite.json
│   │   ├── raw_events_suite.json
│   │   └── mart_orders_suite.json
│   └── checkpoints/
│       └── daily_checkpoint.yml
│
├── orchestration/
│   └── dags/
│       ├── streamvault_daily_dag.py   # Main daily pipeline + Kafka sensor
│       └── data_quality_dag.py        # Data quality every 6 hours
│
└── tests/
    ├── unit/
    │   ├── test_transformations.py
    │   └── test_fraud_logic.py
    └── integration/
        └── test_pipeline_e2e.py
```

---

## Kafka Topics

| Topic              | Partitions | Retention |
|--------------------|-----------|-----------|
| sv.orders.raw      | 6         | 7 days    |
| sv.user_events.raw | 12        | 3 days    |
| sv.inventory.raw   | 3         | 7 days    |
| sv.fraud.alerts    | 3         | 30 days   |

---

## dbt Medallion Architecture

| Layer        | Schema        | Materialisation | Purpose                              |
|--------------|---------------|-----------------|--------------------------------------|
| Staging      | `staging`     | View            | Light cleaning, renaming, filtering  |
| Intermediate | `intermediate`| Table           | Joins, aggregations, enrichment      |
| Marts        | `marts`       | Table           | Business-facing analytical tables    |

---

## Fraud Detection Rules

| Rule              | Condition                                          | Score Formula                              |
|-------------------|----------------------------------------------------|--------------------------------------------|
| HIGH_VELOCITY     | >5 orders per user in 10-min sliding window        | min(1.0, order_count / 10.0)               |
| DISCOUNT_ABUSE    | discount_pct > 40 AND net_order_value > 500        | (discount_pct/100) × min(1.0, value/1000)  |
| GEO_ANOMALY       | >3 distinct regions per user in 60-min window      | min(1.0, distinct_regions / 5.0)           |

---

## Running Tests

### Unit Tests (no infrastructure required)

```bash
pip install pyspark faker confluent-kafka psycopg2-binary
python -m pytest tests/unit/ -v
```

### Integration Tests (requires Docker stack)

```bash
python -m pytest tests/integration/ -v
```

---

## Deviations from Spec

1. **Kafka internal listener**: Uses `kafka:29092` (internal Docker network) and `localhost:9092` (external). Set `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` for services inside Docker, `localhost:9092` for local dev tools.

2. **Airflow Celery Worker**: Added `airflow-worker` service for full Celery executor support alongside webserver and scheduler.

3. **MinIO bucket init**: Added `minio-init` service that automatically creates the `streamvault` bucket on first startup.

4. **Schema Registry**: Added `schema-registry` service to the docker-compose (required for Avro schema registration) — it was implied by the spec but not listed in the service table.

---

## Troubleshooting

**Kafka connection refused inside Docker**: Ensure you use `kafka:29092` (not `kafka:9092`) for inter-container communication.

**dbt "relation does not exist"**: Run `dbt run --select staging` first. Check that `POSTGRES_HOST=postgres` (not localhost) in your environment.

**Spark job OOM**: Increase `SPARK_WORKER_MEMORY` in docker-compose.yml to `4G` and restart the worker.

**Airflow DAG not appearing**: Check scheduler logs with `docker compose logs airflow-scheduler`. Syntax errors in DAG files are silently swallowed.

**Great Expectations SQLAlchemy error**: Verify `POSTGRES_HOST=postgres` and that the GE connection string uses `postgresql+psycopg2://`.
