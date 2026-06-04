@echo off
REM StreamVault Setup Script for Windows
REM Run this from the streamvault\ directory

echo ============================================================
echo  StreamVault Analytics Platform - Windows Setup
echo ============================================================

REM Step 1: Install Python dependencies
echo.
echo [1/5] Installing Python dependencies...
pip install confluent-kafka==2.3.0 faker==22.0.0 requests==2.31.0 psycopg2-binary==2.9.9 great-expectations==0.18.8 dbt-postgres==1.7.4 boto3==1.34.11
if errorlevel 1 (
    echo ERROR: pip install failed. Make sure Python and pip are available.
    pause
    exit /b 1
)
echo [OK] Python dependencies installed.

REM Step 2: Copy env file
echo.
echo [2/5] Setting up environment...
if not exist .env (
    copy .env.example .env
    echo [OK] .env created from .env.example
    echo      IMPORTANT: Edit .env and add your AIRFLOW_FERNET_KEY
    echo      Generate one with: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
) else (
    echo [OK] .env already exists, skipping.
)

REM Step 3: Start Docker services
echo.
echo [3/5] Starting Docker services...
docker compose up -d --remove-orphans
if errorlevel 1 (
    echo ERROR: docker compose failed. Make sure Docker Desktop is running.
    pause
    exit /b 1
)
echo [OK] Docker services started.

REM Step 4: Wait for services
echo.
echo [4/5] Waiting 60 seconds for services to become healthy...
timeout /t 60 /nobreak

REM Step 5: Init Kafka and Schemas
echo.
echo [5/5] Initializing Kafka topics and Schema Registry...
set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
set SCHEMA_REGISTRY_URL=http://localhost:8081
python ingestion\create_topics.py
if errorlevel 1 (
    echo WARNING: create_topics.py failed. Kafka may not be ready yet.
    echo          Try running it manually: python ingestion\create_topics.py
)

python ingestion\schemas\register_schemas.py
if errorlevel 1 (
    echo WARNING: register_schemas.py failed. Schema Registry may not be ready yet.
    echo          Try running it manually: python ingestion\schemas\register_schemas.py
)

echo.
echo ============================================================
echo  Setup complete! Services available at:
echo  - Airflow UI:     http://localhost:8082   (admin / admin)
echo  - Spark UI:       http://localhost:8080
echo  - MinIO Console:  http://localhost:9001   (minioadmin / minioadmin)
echo  - Kafka:          localhost:9092
echo  - PostgreSQL:     localhost:5432          (sv_user / sv_pass)
echo ============================================================
echo.
echo Next steps:
echo   1. Start a producer:  python ingestion\producers\orders_producer.py --rate 10 --duration 300
echo   2. Run dbt:           cd dbt_project ^&^& dbt run
echo   3. Open Airflow:      http://localhost:8082
pause
