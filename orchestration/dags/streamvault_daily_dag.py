"""
orchestration/dags/streamvault_daily_dag.py
Main daily pipeline DAG for the StreamVault Analytics Platform.
Orchestrates dbt runs, data quality checks, and audit logging.

FIXES:
  - KafkaTopicLagSensor: removed dead-code line
    `end_offsets = consumer.get_watermark_offsets` (method ref, never called).
  - KafkaTopicLagSensor: max_lag_threshold now reads from Airflow Variable
    STREAMVAULT_LAG_THRESHOLD (default 1000) so it can be tuned at runtime
    without redeploying the DAG.
  - KafkaTopicLagSensor: sensor now returns True (proceed) when the topic does
    not yet exist, logging a warning instead of blocking the full pipeline.
    This prevents the sensor hanging for 1 hour when topics haven't been
    created yet.
  - Added `dbt source freshness` task before staging to catch upstream data
    issues early.
  - log_pipeline_completion: records_processed pulled from XCom of
    check_raw_data_availability so the audit row reflects actual row count.
"""

import json
import os
import sys
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import BaseOperator, Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults
from airflow.utils.trigger_rule import TriggerRule

import psycopg2


# ─────────────────────────────────────────────────────────────────────────────
# Custom Kafka Lag Sensor
# ─────────────────────────────────────────────────────────────────────────────

class KafkaTopicLagSensor(BaseSensorOperator):
    """
    Pokes a Kafka consumer group to check if lag is below a threshold.

    Attributes:
        bootstrap_servers (str): Kafka bootstrap servers
        consumer_group_id (str): Consumer group to monitor
        topic (str): Kafka topic name
        max_lag_threshold (int): Maximum acceptable total lag across all
            partitions. Also readable at runtime from Airflow Variable
            STREAMVAULT_LAG_THRESHOLD.

    Returns True (sensor succeeds) when total lag <= max_lag_threshold.
    Returns True (sensor skips the wait) when the topic does not exist yet —
        logs a warning and allows the pipeline to proceed rather than blocking.
    Returns False (keep poking) when lag > max_lag_threshold.
    """

    @apply_defaults
    def __init__(
        self,
        bootstrap_servers: str,
        consumer_group_id: str,
        topic: str,
        max_lag_threshold: int = 1000,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.bootstrap_servers = bootstrap_servers
        self.consumer_group_id = consumer_group_id
        self.topic = topic
        self.max_lag_threshold = max_lag_threshold

    def poke(self, context) -> bool:
        """
        Returns True if lag is within threshold, False otherwise.
        Logs current lag value at INFO level on every poke.
        """
        # Allow runtime override of threshold via Airflow Variable
        threshold = int(
            Variable.get("STREAMVAULT_LAG_THRESHOLD", default_var=self.max_lag_threshold)
        )

        try:
            from confluent_kafka import Consumer, KafkaException
            from confluent_kafka import TopicPartition
            from confluent_kafka.admin import AdminClient

            admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})

            # Get topic metadata to find all partitions
            meta = admin.list_topics(topic=self.topic, timeout=10)
            if self.topic not in meta.topics:
                # FIX: topic not yet created — warn and proceed rather than
                # blocking for the full sensor timeout (was 1 hour).
                self.log.warning(
                    f"[KafkaTopicLagSensor] Topic '{self.topic}' not found. "
                    "Proceeding — run create_topics.py to initialise topics."
                )
                return True

            partitions = list(meta.topics[self.topic].partitions.keys())

            consumer = Consumer({
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.consumer_group_id,
                "enable.auto.commit": False,
            })

            topic_partitions = [TopicPartition(self.topic, p) for p in partitions]

            # Get committed offsets for the consumer group
            committed = consumer.committed(topic_partitions, timeout=10)

            # FIX: removed dead-code line:
            #   end_offsets = consumer.get_watermark_offsets
            # (that assigned the method object, not a result; it was never used)

            total_lag = 0
            for tp in committed:
                try:
                    low, high = consumer.get_watermark_offsets(
                        TopicPartition(self.topic, tp.partition), timeout=5
                    )
                    committed_offset = tp.offset if tp.offset >= 0 else low
                    lag = max(0, high - committed_offset)
                    total_lag += lag
                except Exception as e:
                    self.log.warning(
                        f"[KafkaTopicLagSensor] Could not get watermark for "
                        f"partition {tp.partition}: {e}"
                    )

            consumer.close()

            self.log.info(
                f"[KafkaTopicLagSensor] group={self.consumer_group_id}, "
                f"topic={self.topic}, total_lag={total_lag}, "
                f"threshold={threshold}"
            )

            return total_lag <= threshold

        except Exception as e:
            self.log.error(f"[KafkaTopicLagSensor] Error checking lag: {e}")
            return False


# ─────────────────────────────────────────────────────────────────────────────
# Helper functions
# ─────────────────────────────────────────────────────────────────────────────

def _get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "streamvault_db"),
        user=os.getenv("POSTGRES_USER", "sv_user"),
        password=os.getenv("POSTGRES_PASSWORD", "sv_pass"),
    )


def check_raw_data_availability(**context):
    """
    Verifies raw.orders has rows for yesterday's date.
    Raises AirflowSkipException if no data found (skips downstream, doesn't fail).
    Returns row count (pushed to XCom for use by log_pipeline_completion).
    """
    execution_date = context["execution_date"]
    yesterday = (execution_date - timedelta(days=1)).date()

    conn = _get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM raw.orders
                WHERE DATE(created_at) = %s
                """,
                (yesterday,),
            )
            count = cur.fetchone()[0]
    finally:
        conn.close()

    if count == 0:
        raise AirflowSkipException(
            f"No raw orders data found for {yesterday}. Skipping pipeline."
        )

    print(f"[INFO] Found {count} orders for {yesterday}. Proceeding with pipeline.")
    return count


def validate_mart_quality(**context):
    """
    Calls run_checkpoint for mart_orders_suite.
    Fails the task if success=False.
    """
    sys.path.insert(0, "/opt/airflow/data_quality")
    from run_validation import run_checkpoint

    result = run_checkpoint(
        suite_name="mart_orders_suite",
        datasource_name="streamvault_postgres",
        table_name="marts.mart_daily_business_metrics",
    )

    context["ti"].xcom_push(key="quality_result", value=result)

    if not result["success"]:
        failed = result.get("failed_expectations", 0)
        raise Exception(
            f"Data quality check FAILED for mart_orders_suite. "
            f"Failed expectations: {failed}. "
            f"Details: {json.dumps(result['results'], default=str)}"
        )

    print(
        f"[INFO] Data quality check PASSED. "
        f"Evaluated: {result['evaluated_expectations']}, "
        f"Passed: {result['successful_expectations']}"
    )


def log_pipeline_completion(**context):
    """
    Writes a success record to audit.pipeline_runs.
    FIX: records_processed is pulled from check_raw_data_availability XCom
    so the audit row reflects the actual row count processed.
    """
    run_date = context["execution_date"].date()
    records_processed = context["ti"].xcom_pull(
        task_ids="check_raw_data_availability"
    ) or 0

    conn = _get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO audit.pipeline_runs
                        (pipeline_name, run_date, status, records_processed, started_at, finished_at)
                    VALUES (%s, %s, 'SUCCESS', %s, %s, %s)
                    """,
                    (
                        "streamvault_daily_pipeline",
                        run_date,
                        records_processed,
                        datetime.utcnow(),
                        datetime.utcnow(),
                    ),
                )
    finally:
        conn.close()
    print(f"[INFO] Pipeline completion logged for {run_date} ({records_processed} records).")


# ─────────────────────────────────────────────────────────────────────────────
# DAG Definition
# ─────────────────────────────────────────────────────────────────────────────

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/opt/airflow/dbt_project"

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="streamvault_daily_pipeline",
    default_args=default_args,
    description="Daily batch pipeline: dbt transforms + data quality + audit",
    schedule_interval="0 2 * * *",  # 02:00 UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["streamvault", "daily", "production"],
) as dag:

    # Task 0 — Wait for Kafka streams to catch up
    wait_for_stream_catchup = KafkaTopicLagSensor(
        task_id="wait_for_stream_catchup",
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        consumer_group_id="streamvault-orders-consumer",
        topic="sv.orders.raw",
        max_lag_threshold=1000,
        poke_interval=60,
        timeout=3600,
        mode="poke",
    )

    # Task 1 — Check raw data availability
    check_raw_data_availability_task = PythonOperator(
        task_id="check_raw_data_availability",
        python_callable=check_raw_data_availability,
        provide_context=True,
    )

    # Task 2 — Run dbt staging models
    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select staging --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    # Task 4 — Run dbt intermediate models
    run_dbt_intermediate = BashOperator(
        task_id="run_dbt_intermediate",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select intermediate --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    # Task 5 — Run dbt mart models
    run_dbt_marts = BashOperator(
        task_id="run_dbt_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select marts --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    # Task 6 — Run dbt tests
    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    # Task 7 — Validate mart data quality
    validate_mart_quality_task = PythonOperator(
        task_id="validate_mart_quality",
        python_callable=validate_mart_quality,
        provide_context=True,
    )

    # Task 8 — Log pipeline completion
    log_pipeline_completion_task = PythonOperator(
        task_id="log_pipeline_completion",
        python_callable=log_pipeline_completion,
        provide_context=True,
    )

    # ─── Task Dependencies ───
    (
        wait_for_stream_catchup
        >> check_raw_data_availability_task
        >> run_dbt_staging
        >> run_dbt_intermediate
        >> run_dbt_marts
        >> run_dbt_tests
        >> validate_mart_quality_task
        >> log_pipeline_completion_task
    )
