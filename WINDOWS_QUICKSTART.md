# StreamVault — Windows Quickstart (Fix for All Errors)

## Errors You Saw & Their Fixes

| Error | Cause | Fix |
|---|---|---|
| `version` obsolete warning | Removed from docker-compose | Already fixed in this version |
| `unable to get image 'minio/mc'` | Docker Desktop not started | Start Docker Desktop first |
| `No module named 'confluent_kafka'` | Dependencies not installed | Run `pip install` below |
| `Failed to resolve 'schema-registry'` | Wrong hostname for local scripts | Use `localhost:8081` locally |
| `dbt: command not found` | dbt not installed | Run `pip install dbt-postgres` |

---

## Step-by-Step Setup (Windows)

### 0. Prerequisites

```
- Docker Desktop installed and RUNNING (check system tray icon)
- Python 3.10+ (Miniconda is fine)
- At least 8 GB RAM free
```

### 1. Install Python Dependencies

Open **Anaconda Prompt** or **Command Prompt** inside the `streamvault\` folder:

```cmd
pip install confluent-kafka==2.3.0 faker==22.0.0 requests==2.31.0 psycopg2-binary==2.9.9 dbt-postgres==1.7.4 great-expectations==0.18.8 boto3==1.34.11 cryptography
```

### 2. Generate Fernet Key and Set Up .env

```cmd
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Copy the output, then:

```cmd
copy .env.example .env
```

Open `.env` in Notepad and replace `your_fernet_key_here` with the key you just generated.

### 3. Start Docker Desktop

Make sure the Docker whale icon in the system tray shows "Docker Desktop is running".

### 4. Start All Services

```cmd
docker compose up -d
```

Wait and check status (repeat until all show `healthy`):

```cmd
docker compose ps
```

This takes **2–3 minutes**. Be patient.

### 5. Create Kafka Topics (local)

```cmd
set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python ingestion\create_topics.py
```

### 6. Register Avro Schemas (local)

```cmd
set SCHEMA_REGISTRY_URL=http://localhost:8081
python ingestion\schemas\register_schemas.py
```

### 7. Run dbt Transformations

```cmd
cd dbt_project
copy profiles.yml.example profiles.yml

set POSTGRES_HOST=localhost
set POSTGRES_USER=sv_user
set POSTGRES_PASSWORD=sv_pass
set POSTGRES_DB=streamvault_db
set POSTGRES_PORT=5432

dbt run
dbt test
cd ..
```

### 8. Start a Producer (optional — generates data)

Open a **new** Command Prompt window in the `streamvault\` folder:

```cmd
set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python ingestion\producers\orders_producer.py --rate 10 --duration 300
```

### 9. Open Airflow UI

Go to http://localhost:8082 and log in with **admin / admin**.

Trigger the `streamvault_daily_pipeline` DAG manually.

---

## Service Reference

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8082 | admin / admin |
| Spark Master | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Schema Registry | http://localhost:8081/subjects | — |
| PostgreSQL | localhost:5432, DB=streamvault_db | sv_user / sv_pass |

---

## Troubleshooting

### Docker Desktop won't start

Ensure WSL 2 is enabled:
```cmd
wsl --install
wsl --set-default-version 2
```
Then restart your computer and try again.

### `docker compose up` fails with "pipe not found"

Docker Desktop is not running. Look for the whale icon in the system tray and wait for it to say "Docker Desktop is running".

### Kafka topics fail after Docker starts

Kafka takes ~30–45 seconds after `docker compose ps` shows healthy. Wait, then retry:
```cmd
python ingestion\create_topics.py
```

### dbt run fails with "relation does not exist"

Make sure `POSTGRES_HOST=localhost` is set (not `postgres` — that only works inside Docker):
```cmd
set POSTGRES_HOST=localhost
dbt run --select staging
dbt run --select intermediate
dbt run --select marts
```

### Schema Registry "Max retries exceeded"

The Schema Registry container is not ready yet, or you're using `schema-registry` as the hostname from outside Docker. Always use `http://localhost:8081` when running scripts from your Windows terminal.

---

## Important: Hostname Rules

| Where you run the script | Kafka | Schema Registry | PostgreSQL |
|---|---|---|---|
| **Your Windows terminal** | `localhost:9092` | `http://localhost:8081` | `localhost:5432` |
| **Inside Docker container** | `kafka:29092` | `http://schema-registry:8081` | `postgres:5432` |

The `.env` file uses Docker-internal hostnames because it's used **by services inside Docker**. When you run Python scripts from your Windows terminal, override the env vars with `localhost`.
