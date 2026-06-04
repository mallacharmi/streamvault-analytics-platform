# StreamVault v3 — Bug Fixes

This document summarises every fix applied to the codebase.

---

## Critical fixes

### 1. `streaming/jobs/orders_stream_job.py`
**Bug**: `outputMode("update")` on the Parquet file sink.  
Parquet file sinks in Spark Structured Streaming only support `append` mode.
Using `update` throws `AnalysisException` at job startup.  
**Fix**: Changed to `outputMode("append")`.

---

### 2. `streaming/jobs/fraud_detection_job.py`
**Bug A**: Three fraud-rule DataFrames (sliding window, no-window filter,
tumbling window) were union'd into a single streaming DataFrame before being
written. Unioning stateful streaming DataFrames that use different window
types can raise `AnalysisException` in Spark Structured Streaming.  
**Fix**: Each fraud rule now runs as its own independent `writeStream` query
with a dedicated checkpoint location.

**Bug B**: Dead-code function `write_fraud_alerts` was defined but never
called, causing confusion about which sink was active.  
**Fix**: Removed `write_fraud_alerts`. The active sink is
`_make_sink` (called via per-rule `_velocity_sink`, `_discount_sink`,
`_geo_sink`).

---

### 3. `orchestration/dags/streamvault_daily_dag.py`
**Bug A**: `KafkaTopicLagSensor` had a dead-code assignment:
```python
end_offsets = consumer.get_watermark_offsets  # assigns method object, not result
```
This was harmless at runtime but misleading.  
**Fix**: Line removed.

**Bug B**: When the topic `sv.orders.raw` did not yet exist (before
`create_topics.py` is run), the sensor returned `False` on every poke and
silently blocked the DAG for the full 1-hour timeout.  
**Fix**: If the topic is not found, the sensor now logs a warning and returns
`True` (proceeds), rather than waiting indefinitely.

**Bug C**: `max_lag_threshold` was hardcoded to `1000` with no way to tune it
without redeploying the DAG.  
**Fix**: Threshold is now read from Airflow Variable `STREAMVAULT_LAG_THRESHOLD`
at poke time (falls back to the constructor default if not set).

**Bug D**: `log_pipeline_completion` hardcoded `records_processed=0` in the
audit row, making the audit table useless for tracking pipeline volume.  
**Fix**: `records_processed` is now pulled from the XCom of
`check_raw_data_availability`, which already counts and returns the row count.

**Improvement**: Added `run_dbt_source_freshness` task between
`check_raw_data_availability` and `run_dbt_staging`. This surfaces stale or
missing upstream data before running potentially expensive dbt models.

---

### 4. `tests/unit/test_fraud_logic.py` + `tests/unit/test_transformations.py`
**Bug A**: Each test class created and tore down its own `SparkSession`. Since
PySpark sessions are JVM singletons, `tearDownClass` on the first class closed
the session the next class needed, producing `SparkContext already stopped`
errors.  
**Fix**: Both test files now use a module-level `setUpModule` / `tearDownModule`
to share a single session across all classes.

**Bug B** (fraud tests): `test_fraud_score_formula` used `if flagged:` before
checking the score, meaning the test passed vacuously when no rows were
flagged.  
**Fix**: Changed to `self.assertGreater(len(flagged), 0, ...)` so a missing
detection is an explicit failure.

---

## Setup reminder

Before running `docker compose up -d` for the first time:

```bash
# 1. Copy and fill in .env
cp .env.example .env

# 2. Generate a real Fernet key and paste it into .env as AIRFLOW_FERNET_KEY
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 3. Bring up ALL services (schema-registry, spark-master, spark-worker must be included)
docker compose up -d

# 4. Wait for all services to be healthy, then create topics
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python ingestion/create_topics.py

# 5. Register Avro schemas
SCHEMA_REGISTRY_URL=http://localhost:8081 python ingestion/schemas/register_schemas.py

# 6. Copy profiles.yml for dbt
cp dbt_project/profiles.yml.example dbt_project/profiles.yml
```

### Airflow Variable for lag threshold (optional)
In the Airflow UI → Admin → Variables, add:
- Key: `STREAMVAULT_LAG_THRESHOLD`
- Value: `1000` (or whatever threshold suits your environment)

If the variable is absent the sensor falls back to the hardcoded default.
