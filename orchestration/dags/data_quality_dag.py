"""
orchestration/dags/data_quality_dag.py
Runs data quality checks every 6 hours and alerts on failures.
DAG ID: streamvault_data_quality
"""

import json
import os
import sys
from datetime import datetime, timedelta

import boto3
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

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


def _run_validation(suite_name: str, table_name: str) -> dict:
    """Shared helper to run a GE checkpoint."""
    sys.path.insert(0, "/opt/airflow/data_quality")
    from run_validation import run_checkpoint
    return run_checkpoint(
        suite_name=suite_name,
        datasource_name="streamvault_postgres",
        table_name=table_name,
    )


def validate_raw_orders(**context):
    """Validates raw.orders using raw_orders_suite."""
    result = _run_validation("raw_orders_suite", "raw.orders")
    context["ti"].xcom_push(key="result", value=result)
    print(f"[INFO] raw_orders validation: success={result['success']}")
    return result


def validate_raw_events(**context):
    """Validates raw.user_events using raw_events_suite."""
    result = _run_validation("raw_events_suite", "raw.user_events")
    context["ti"].xcom_push(key="result", value=result)
    print(f"[INFO] raw_events validation: success={result['success']}")
    return result


def generate_quality_report(**context):
    """
    Collects results from XCom of both upstream tasks.
    Writes a consolidated JSON report to MinIO.
    """
    ti = context["ti"]
    execution_date = context["execution_date"]

    orders_result = ti.xcom_pull(task_ids="validate_raw_orders", key="result")
    events_result = ti.xcom_pull(task_ids="validate_raw_events", key="result")

    report = {
        "generated_at": execution_date.isoformat(),
        "run_date": execution_date.strftime("%Y-%m-%d"),
        "validations": {
            "raw_orders": orders_result,
            "raw_events": events_result,
        },
        "overall_success": bool(
            (orders_result or {}).get("success", False)
            and (events_result or {}).get("success", False)
        ),
    }

    report_json = json.dumps(report, indent=2, default=str)
    report_date = execution_date.strftime("%Y-%m-%d")
    minio_path = f"quality_reports/{report_date}/report.json"

    try:
        import boto3
        from botocore.client import Config

        s3 = boto3.client(
            "s3",
            endpoint_url=f"http://{os.getenv('MINIO_ENDPOINT', 'minio:9000')}",
            aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
            config=Config(signature_version="s3v4"),
        )
        s3.put_object(
            Bucket="streamvault",
            Key=minio_path,
            Body=report_json.encode("utf-8"),
            ContentType="application/json",
        )
        print(f"[INFO] Quality report written to s3a://streamvault/{minio_path}")
    except Exception as e:
        print(f"[WARNING] Could not write report to MinIO: {e}")

    # Push consolidated report to XCom
    context["ti"].xcom_push(key="quality_report", value=report)
    return report


def alert_on_failure(**context):
    """
    Runs only if validate_raw_orders OR validate_raw_events failed.
    Logs a QUALITY_FAILURE record to audit.pipeline_runs.
    """
    ti = context["ti"]
    execution_date = context["execution_date"]
    run_date = execution_date.date()

    orders_result = ti.xcom_pull(task_ids="validate_raw_orders", key="result") or {}
    events_result = ti.xcom_pull(task_ids="validate_raw_events", key="result") or {}

    failed_suites = []
    if not orders_result.get("success", True):
        failed_suites.append("raw_orders_suite")
    if not events_result.get("success", True):
        failed_suites.append("raw_events_suite")

    error_message = f"Quality failure in suites: {', '.join(failed_suites)}"
    print(f"[ALERT] {error_message}")

    conn = _get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO audit.pipeline_runs
                        (pipeline_name, run_date, status, error_message, started_at, finished_at)
                    VALUES (%s, %s, 'QUALITY_FAILURE', %s, NOW(), NOW())
                    """,
                    ("streamvault_data_quality", run_date, error_message),
                )
    finally:
        conn.close()

    print(f"[INFO] Quality failure logged for {run_date}.")


# ─────────────────────────────────────────────────────────────────────────────
# DAG Definition
# ─────────────────────────────────────────────────────────────────────────────

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="streamvault_data_quality",
    default_args=default_args,
    description="Runs data quality checks every 6 hours and alerts on failures",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["streamvault", "data-quality"],
) as dag:

    validate_raw_orders_task = PythonOperator(
        task_id="validate_raw_orders",
        python_callable=validate_raw_orders,
        provide_context=True,
    )

    validate_raw_events_task = PythonOperator(
        task_id="validate_raw_events",
        python_callable=validate_raw_events,
        provide_context=True,
    )

    generate_quality_report_task = PythonOperator(
        task_id="generate_quality_report",
        python_callable=generate_quality_report,
        provide_context=True,
    )

    alert_on_failure_task = PythonOperator(
        task_id="alert_on_failure",
        python_callable=alert_on_failure,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # ─── Task Dependencies ───
    # validate_raw_orders ──┐
    #                       ├──► generate_quality_report
    # validate_raw_events ──┘
    #         │
    # alert_on_failure (trigger_rule='one_failed')

    [validate_raw_orders_task, validate_raw_events_task] >> generate_quality_report_task
    [validate_raw_orders_task, validate_raw_events_task] >> alert_on_failure_task
