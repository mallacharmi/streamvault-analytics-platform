"""
tests/unit/test_transformations.py
Unit tests for Spark transformation functions in the StreamVault platform.
Uses PySpark local mode — no cluster required.

FIX: Shared module-level SparkSession to avoid SparkContext-already-stopped
errors when multiple test classes run sequentially in the same process.
"""

import unittest
from decimal import Decimal
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)


# ── Module-level shared session ───────────────────────────────────────────────

_SPARK = None


def setUpModule():
    global _SPARK
    _SPARK = (
        SparkSession.builder
        .appName("StreamVault-UnitTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def tearDownModule():
    global _SPARK
    if _SPARK:
        _SPARK.stop()
        _SPARK = None


class TestCalculateOrderValue(unittest.TestCase):

    def _make_df(self, rows):
        schema = StructType([
            StructField("order_id",     StringType(),        True),
            StructField("quantity",     IntegerType(),        True),
            StructField("unit_price",   DecimalType(10, 2),  True),
            StructField("discount_pct", DecimalType(5, 2),   True),
        ])
        return _SPARK.createDataFrame(rows, schema)

    def test_gross_order_value(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import calculate_order_value

        df = self._make_df([("ORD-001", 3, Decimal("100.00"), Decimal("0.00"))])
        result = calculate_order_value(df).collect()[0]
        self.assertAlmostEqual(float(result["gross_order_value"]), 300.00, places=2)

    def test_net_order_value_with_discount(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import calculate_order_value

        # 3 * 100.00 = 300.00 gross; 300.00 * (1 - 10/100) = 270.00 net
        df = self._make_df([("ORD-002", 3, Decimal("100.00"), Decimal("10.00"))])
        result = calculate_order_value(df).collect()[0]
        self.assertAlmostEqual(float(result["gross_order_value"]), 300.00, places=2)
        self.assertAlmostEqual(float(result["net_order_value"]), 270.0, places=4)

    def test_net_order_value_no_discount(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import calculate_order_value

        df = self._make_df([("ORD-003", 2, Decimal("50.00"), Decimal("0.00"))])
        result = calculate_order_value(df).collect()[0]
        self.assertAlmostEqual(float(result["net_order_value"]), 100.00, places=4)


class TestClassifyOrderSize(unittest.TestCase):

    def _make_df_with_net(self, net_values):
        schema = StructType([
            StructField("order_id",       StringType(),       True),
            StructField("net_order_value", DecimalType(14, 4), True),
        ])
        rows = [(f"ORD-{i:03d}", Decimal(str(v))) for i, v in enumerate(net_values)]
        return _SPARK.createDataFrame(rows, schema)

    def _get_buckets(self, net_values):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import classify_order_size
        df = self._make_df_with_net(net_values)
        return {row["order_id"]: row["order_size_bucket"] for row in classify_order_size(df).collect()}

    def test_micro_bucket(self):
        buckets = self._get_buckets([0.01, 49.99])
        self.assertEqual(buckets["ORD-000"], "micro")
        self.assertEqual(buckets["ORD-001"], "micro")

    def test_small_bucket_boundary(self):
        buckets = self._get_buckets([50.00, 199.99])
        self.assertEqual(buckets["ORD-000"], "small")
        self.assertEqual(buckets["ORD-001"], "small")

    def test_medium_bucket_boundary(self):
        buckets = self._get_buckets([200.00, 999.99])
        self.assertEqual(buckets["ORD-000"], "medium")
        self.assertEqual(buckets["ORD-001"], "medium")

    def test_large_bucket_boundary(self):
        buckets = self._get_buckets([1000.00, 4999.99])
        self.assertEqual(buckets["ORD-000"], "large")
        self.assertEqual(buckets["ORD-001"], "large")

    def test_whale_bucket(self):
        buckets = self._get_buckets([5000.00, 99999.99])
        self.assertEqual(buckets["ORD-000"], "whale")
        self.assertEqual(buckets["ORD-001"], "whale")


class TestParseKafkaMessage(unittest.TestCase):

    def test_parse_returns_correct_schema(self):
        import sys, os, json
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import parse_kafka_message, ORDER_SCHEMA

        now = datetime.now(timezone.utc).isoformat()
        event = {
            "order_id": "ORD-TEST",
            "user_id": "USR-001",
            "product_id": "PROD-001",
            "quantity": 2,
            "unit_price": 99.99,
            "discount_pct": 10.0,
            "order_status": "delivered",
            "region": "north",
            "created_at": now,
            "source_topic": "sv.orders.raw",
        }
        kafka_schema = StructType([
            StructField("value",     StringType(), True),
            StructField("topic",     StringType(), True),
            StructField("partition", IntegerType(), True),
            StructField("offset",    IntegerType(), True),
            StructField("timestamp", TimestampType(), True),
        ])
        row = (json.dumps(event), "sv.orders.raw", 0, 100, datetime.now())
        mock_df = _SPARK.createDataFrame([row], schema=kafka_schema)
        mock_df = mock_df.withColumn("value", F.col("value").cast("binary"))

        result_df = parse_kafka_message(mock_df, ORDER_SCHEMA)
        columns = result_df.columns

        self.assertIn("order_id", columns)
        self.assertIn("kafka_topic", columns)
        self.assertIn("kafka_partition", columns)
        self.assertIn("kafka_offset", columns)
        self.assertIn("kafka_timestamp", columns)

        row = result_df.collect()[0]
        self.assertEqual(row["order_id"], "ORD-TEST")
        self.assertEqual(row["kafka_topic"], "sv.orders.raw")


class TestWindowedOrderMetrics(unittest.TestCase):

    def test_aggregation_correctness(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from orders_stream_job import calculate_order_value, classify_order_size, compute_windowed_order_metrics

        schema = StructType([
            StructField("order_id",     StringType(),       True),
            StructField("user_id",      StringType(),       True),
            StructField("quantity",     IntegerType(),      True),
            StructField("unit_price",   DecimalType(10,2),  True),
            StructField("discount_pct", DecimalType(5,2),   True),
            StructField("order_status", StringType(),       True),
            StructField("region",       StringType(),       True),
            StructField("created_at",   TimestampType(),    True),
        ])
        ts = datetime(2024, 1, 15, 10, 0, 0)
        rows = [
            ("ORD-001", "USR-1", 1, Decimal("100.00"), Decimal("0.00"), "delivered", "north", ts),
            ("ORD-002", "USR-2", 2, Decimal("50.00"),  Decimal("0.00"), "cancelled", "north", ts),
            ("ORD-003", "USR-3", 1, Decimal("200.00"), Decimal("10.00"), "delivered", "south", ts),
        ]
        df = _SPARK.createDataFrame(rows, schema)
        df = calculate_order_value(df)
        df = classify_order_size(df)
        df = df.withWatermark("created_at", "10 minutes")

        metrics = compute_windowed_order_metrics(df)
        result = metrics.collect()

        self.assertGreater(len(result), 0)
        cols = result[0].asDict().keys()
        for expected_col in [
            "window_start", "window_end", "total_orders",
            "total_gross_value", "total_net_value", "avg_discount_pct", "cancelled_orders"
        ]:
            self.assertIn(expected_col, cols)


if __name__ == "__main__":
    unittest.main()
