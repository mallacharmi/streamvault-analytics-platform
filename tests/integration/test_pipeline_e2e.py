"""
tests/integration/test_pipeline_e2e.py
End-to-end integration tests for the StreamVault pipeline.
Requires the full Docker environment to be running.
"""

import json
import os
import time
import unittest
import uuid
from datetime import datetime, timezone

import psycopg2
import requests


POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamvault_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sv_pass")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")


def get_pg_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


class TestDatabaseSchema(unittest.TestCase):
    """Verify database schema is initialised correctly."""

    def test_schemas_exist(self):
        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT schema_name FROM information_schema.schemata
                    WHERE schema_name IN ('raw', 'staging', 'intermediate', 'marts', 'audit')
                    """
                )
                found = {row[0] for row in cur.fetchall()}
        finally:
            conn.close()

        self.assertIn("raw", found)
        self.assertIn("staging", found)
        self.assertIn("intermediate", found)
        self.assertIn("marts", found)
        self.assertIn("audit", found)

    def test_raw_orders_table_exists(self):
        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = 'raw' AND table_name = 'orders'
                    """
                )
                cols = {row[0] for row in cur.fetchall()}
        finally:
            conn.close()

        required_cols = {
            "order_id", "user_id", "product_id", "quantity", "unit_price",
            "discount_pct", "order_status", "region", "created_at",
            "ingested_at", "source_topic"
        }
        for col in required_cols:
            self.assertIn(col, cols, f"Missing column: {col}")

    def test_audit_pipeline_runs_table_exists(self):
        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = 'audit' AND table_name = 'pipeline_runs'
                    """
                )
                cols = {row[0] for row in cur.fetchall()}
        finally:
            conn.close()

        required_cols = {
            "run_id", "pipeline_name", "run_date", "status",
            "records_processed", "records_failed", "started_at", "finished_at",
            "error_message"
        }
        for col in required_cols:
            self.assertIn(col, cols, f"Missing audit column: {col}")


class TestProducers(unittest.TestCase):
    """Test producer function outputs."""

    def test_generate_order_event_structure(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../ingestion/producers"))
        from orders_producer import generate_order_event

        event = generate_order_event("north")
        required_keys = [
            "order_id", "user_id", "product_id", "quantity",
            "unit_price", "discount_pct", "order_status",
            "region", "created_at", "source_topic"
        ]
        for key in required_keys:
            self.assertIn(key, event, f"Missing key: {key}")

        self.assertEqual(event["region"], "north")
        self.assertGreater(event["unit_price"], 0)
        self.assertLessEqual(event["unit_price"], 9999.99)
        self.assertGreaterEqual(event["quantity"], 1)
        self.assertIn(event["order_status"], [
            "pending", "confirmed", "shipped", "delivered", "cancelled", "returned"
        ])

        # JSON serialisable
        json.dumps(event)

    def test_generate_order_event_status_weights(self):
        """Delivered should be the most common status."""
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../ingestion/producers"))
        from orders_producer import generate_order_event

        statuses = [generate_order_event("north")["order_status"] for _ in range(1000)]
        delivered_count = statuses.count("delivered")
        cancelled_count = statuses.count("cancelled")
        # Delivered should be more common than cancelled
        self.assertGreater(delivered_count, cancelled_count)

    def test_generate_session_events_ordered(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../ingestion/producers"))
        from events_producer import generate_session_events

        events = generate_session_events("SES-TEST", "USR-TEST", 5)
        self.assertEqual(len(events), 5)

        timestamps = [e["event_timestamp"] for e in events]
        self.assertEqual(timestamps, sorted(timestamps))

    def test_generate_session_events_required_fields(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../ingestion/producers"))
        from events_producer import generate_session_events

        events = generate_session_events("SES-FIELDS", "USR-FIELDS", 3)
        required_keys = [
            "event_id", "user_id", "event_type", "session_id",
            "event_timestamp", "properties"
        ]
        for event in events:
            for key in required_keys:
                self.assertIn(key, event, f"Missing key: {key}")
            self.assertEqual(event["session_id"], "SES-FIELDS")

    def test_generate_inventory_event_sign_consistency(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../ingestion/producers"))
        from inventory_producer import generate_inventory_event

        positive_types = {"restock", "return"}
        negative_types = {"sale", "adjustment", "damage_write_off"}

        for _ in range(500):
            event = generate_inventory_event("WH-NO-001", "PROD-00001")
            update_type = event["update_type"]
            delta = event["quantity_delta"]

            if update_type in positive_types:
                self.assertGreater(delta, 0, f"{update_type} should have positive delta")
            elif update_type in negative_types:
                self.assertLess(delta, 0, f"{update_type} should have negative delta")


class TestAuditLogger(unittest.TestCase):
    """Test audit logging functions."""

    def test_log_pipeline_start_returns_run_id(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/utils"))
        from audit_logger import log_pipeline_start

        from datetime import date
        run_id = log_pipeline_start("test_pipeline_e2e", date.today())
        self.assertIsInstance(run_id, int)
        self.assertGreater(run_id, 0)

        # Verify it's in the DB
        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM audit.pipeline_runs WHERE run_id = %s",
                    (run_id,)
                )
                row = cur.fetchone()
        finally:
            conn.close()

        self.assertIsNotNone(row)
        self.assertEqual(row[0], "RUNNING")

    def test_log_pipeline_success(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/utils"))
        from audit_logger import log_pipeline_start, log_pipeline_success

        from datetime import date
        run_id = log_pipeline_start("test_success", date.today())
        log_pipeline_success(run_id, 999)

        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status, records_processed, finished_at FROM audit.pipeline_runs WHERE run_id = %s",
                    (run_id,)
                )
                row = cur.fetchone()
        finally:
            conn.close()

        self.assertEqual(row[0], "SUCCESS")
        self.assertEqual(row[1], 999)
        self.assertIsNotNone(row[2])

    def test_log_pipeline_failure(self):
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/utils"))
        from audit_logger import log_pipeline_start, log_pipeline_failure

        from datetime import date
        run_id = log_pipeline_start("test_failure", date.today())
        log_pipeline_failure(run_id, "Test error message", records_processed=5)

        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status, error_message, records_failed FROM audit.pipeline_runs WHERE run_id = %s",
                    (run_id,)
                )
                row = cur.fetchone()
        finally:
            conn.close()

        self.assertEqual(row[0], "FAILED")
        self.assertIn("Test error message", row[1])
        self.assertEqual(row[2], 5)


class TestSchemaRegistry(unittest.TestCase):
    """Verify Avro schemas are registered."""

    def test_schemas_registered(self):
        expected_subjects = [
            "sv.orders.raw-value",
            "sv.user_events.raw-value",
            "sv.inventory.raw-value",
        ]
        for subject in expected_subjects:
            url = f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions"
            try:
                response = requests.get(url, timeout=5)
                self.assertEqual(
                    response.status_code, 200,
                    f"Subject not registered: {subject}"
                )
            except requests.ConnectionError:
                self.skipTest("Schema Registry not reachable")


if __name__ == "__main__":
    unittest.main()
