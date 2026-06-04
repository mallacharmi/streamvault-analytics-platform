#!/bin/bash
# StreamVault Setup Script for Linux/macOS
set -e

echo "============================================================"
echo " StreamVault Analytics Platform - Setup"
echo "============================================================"

# Step 1: Install Python dependencies
echo ""
echo "[1/5] Installing Python dependencies..."
pip install \
  confluent-kafka==2.3.0 \
  faker==22.0.0 \
  requests==2.31.0 \
  psycopg2-binary==2.9.9 \
  great-expectations==0.18.8 \
  dbt-postgres==1.7.4 \
  boto3==1.34.11 \
  cryptography
echo "[OK] Python dependencies installed."

# Step 2: Environment
echo ""
echo "[2/5] Setting up environment..."
if [ ! -f .env ]; then
  cp .env.example .env
  # Auto-generate Fernet key
  FERNET_KEY=$(python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())")
  sed -i.bak "s/your_fernet_key_here/${FERNET_KEY}/" .env
  rm -f .env.bak
  echo "[OK] .env created with auto-generated Fernet key."
else
  echo "[OK] .env already exists."
fi

# Step 3: Docker
echo ""
echo "[3/5] Starting Docker services..."
docker compose up -d --remove-orphans
echo "[OK] Docker services started."

# Step 4: Wait
echo ""
echo "[4/5] Waiting 90 seconds for services to become healthy..."
for i in $(seq 1 9); do
  sleep 10
  echo "  ... $((i * 10))s elapsed"
done

# Step 5: Kafka + Schemas
echo ""
echo "[5/5] Initializing Kafka topics and schemas..."
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SCHEMA_REGISTRY_URL=http://localhost:8081

python3 ingestion/create_topics.py && echo "[OK] Kafka topics created." || echo "[WARN] create_topics.py failed - run manually after Kafka is ready."
python3 ingestion/schemas/register_schemas.py && echo "[OK] Schemas registered." || echo "[WARN] register_schemas.py failed - run manually after Schema Registry is ready."

echo ""
echo "============================================================"
echo " Setup complete!"
echo " Services:"
echo "   Airflow UI:     http://localhost:8082  (admin / admin)"
echo "   Spark UI:       http://localhost:8080"
echo "   MinIO Console:  http://localhost:9001  (minioadmin / minioadmin)"
echo "============================================================"
echo ""
echo "Next steps:"
echo "  python3 ingestion/producers/orders_producer.py --rate 10 --duration 300"
echo "  cd dbt_project && dbt run"
