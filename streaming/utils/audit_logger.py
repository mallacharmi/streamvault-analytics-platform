"""
streaming/utils/audit_logger.py
Shared utility for logging pipeline execution state to audit.pipeline_runs.
"""

import os
import psycopg2
from datetime import date, datetime, timezone
from typing import Optional


def _get_connection():
    """Returns a psycopg2 connection using environment variables."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "streamvault_db"),
        user=os.getenv("POSTGRES_USER", "sv_user"),
        password=os.getenv("POSTGRES_PASSWORD", "sv_pass"),
    )


def log_pipeline_start(pipeline_name: str, run_date: date) -> int:
    """
    Inserts a new row into audit.pipeline_runs with status='RUNNING'.
    Returns the generated run_id (SERIAL value).
    """
    conn = _get_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO audit.pipeline_runs
                        (pipeline_name, run_date, status, started_at)
                    VALUES (%s, %s, 'RUNNING', %s)
                    RETURNING run_id
                    """,
                    (pipeline_name, run_date, datetime.now(timezone.utc)),
                )
                run_id = cur.fetchone()[0]
        return run_id
    finally:
        conn.close()


def log_pipeline_success(run_id: int, records_processed: int) -> None:
    """
    Updates audit.pipeline_runs for run_id:
        status = 'SUCCESS'
        records_processed = records_processed
        finished_at = NOW()
    """
    conn = _get_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE audit.pipeline_runs
                    SET
                        status = 'SUCCESS',
                        records_processed = %s,
                        finished_at = %s
                    WHERE run_id = %s
                    """,
                    (records_processed, datetime.now(timezone.utc), run_id),
                )
    finally:
        conn.close()


def log_pipeline_failure(
    run_id: int, error_message: str, records_processed: int = 0
) -> None:
    """
    Updates audit.pipeline_runs for run_id:
        status = 'FAILED'
        records_failed = records_processed
        error_message = error_message
        finished_at = NOW()
    """
    conn = _get_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE audit.pipeline_runs
                    SET
                        status = 'FAILED',
                        records_failed = %s,
                        error_message = %s,
                        finished_at = %s
                    WHERE run_id = %s
                    """,
                    (records_processed, error_message, datetime.now(timezone.utc), run_id),
                )
    finally:
        conn.close()
