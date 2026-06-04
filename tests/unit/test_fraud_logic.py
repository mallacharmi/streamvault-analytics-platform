"""
tests/unit/test_fraud_logic.py
Unit tests for all three fraud detection rules.

FIXES:
  - Shared SparkSession at module level to avoid SparkContext-already-stopped
    errors when test classes run sequentially in the same process.
  - test_fraud_score_formula (HIGH_VELOCITY): hardened the assertion — was
    silently passing when no rows were flagged. Now fails fast with an explicit
    assertGreater before checking the score.
"""

import unittest
from decimal import Decimal
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)


# ── Module-level shared session ───────────────────────────────────────────────
# FIX: was created/torn-down per class, causing SparkContext-already-stopped
# errors when classes run sequentially in the same process.

def _get_spark():
    return (
        SparkSession.builder
        .appName("StreamVault-FraudTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


_SPARK = None


def setUpModule():
    global _SPARK
    _SPARK = _get_spark()


def tearDownModule():
    global _SPARK
    if _SPARK:
        _SPARK.stop()
        _SPARK = None


# ── Schema shared across test classes ─────────────────────────────────────────

ORDER_SCHEMA = StructType([
    StructField("order_id",          StringType(),       True),
    StructField("user_id",           StringType(),       True),
    StructField("quantity",          IntegerType(),      True),
    StructField("unit_price",        DecimalType(10,2),  True),
    StructField("discount_pct",      DecimalType(5,2),   True),
    StructField("gross_order_value", DecimalType(14,2),  True),
    StructField("net_order_value",   DecimalType(14,4),  True),
    StructField("order_status",      StringType(),       True),
    StructField("region",            StringType(),       True),
    StructField("created_at",        TimestampType(),    True),
])


class TestDetectHighVelocity(unittest.TestCase):

    def _make_rows(self, user_id, count, ts=None):
        ts = ts or datetime(2024, 1, 15, 10, 0, 0)
        return [
            (
                f"ORD-{i:03d}", user_id,
                1, Decimal("100.00"), Decimal("0.00"),
                Decimal("100.00"), Decimal("100.00"),
                "delivered", "north", ts,
            )
            for i in range(count)
        ]

    def test_flags_user_with_6_plus_orders_in_window(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_high_velocity

        df = _SPARK.createDataFrame(self._make_rows("USR-HIGHVEL", 7), ORDER_SCHEMA)
        df = df.withWatermark("created_at", "10 minutes")

        result = detect_high_velocity(df).collect()
        flagged = [r for r in result if r["user_id"] == "USR-HIGHVEL"]
        self.assertGreater(len(flagged), 0)
        self.assertEqual(flagged[0]["fraud_rule"], "HIGH_VELOCITY")

    def test_fraud_score_formula(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_high_velocity

        df = _SPARK.createDataFrame(self._make_rows("USR-SCORE", 8), ORDER_SCHEMA)
        df = df.withWatermark("created_at", "10 minutes")
        result = detect_high_velocity(df).collect()

        flagged = [r for r in result if r["user_id"] == "USR-SCORE"]
        # FIX: was `if flagged` — silently passed when nothing was detected.
        self.assertGreater(len(flagged), 0, "Expected USR-SCORE to be flagged")
        score = float(flagged[0]["fraud_score"])
        order_count = flagged[0]["order_count"]
        expected_score = min(1.0, order_count / 10.0)
        self.assertAlmostEqual(score, expected_score, places=3)

    def test_does_not_flag_low_velocity_user(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_high_velocity

        df = _SPARK.createDataFrame(self._make_rows("USR-NORMAL", 3), ORDER_SCHEMA)
        df = df.withWatermark("created_at", "10 minutes")
        result = detect_high_velocity(df).collect()

        flagged = [r for r in result if r["user_id"] == "USR-NORMAL"]
        self.assertEqual(len(flagged), 0)


class TestDetectDiscountAbuse(unittest.TestCase):

    def _make_df(self, rows):
        return _SPARK.createDataFrame(rows, ORDER_SCHEMA)

    def test_flags_discount_above_40_and_value_above_500(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_discount_abuse

        ts = datetime.now(timezone.utc)
        rows = [(
            "ORD-ABUSE", "USR-DISC",
            1, Decimal("1000.00"), Decimal("45.00"),
            Decimal("1000.00"), Decimal("550.00"),
            "delivered", "north", ts,
        )]
        result = detect_discount_abuse(self._make_df(rows)).collect()
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["fraud_rule"], "DISCOUNT_ABUSE")
        self.assertEqual(result[0]["order_id"], "ORD-ABUSE")

    def test_boundary_discount_exactly_40_not_flagged(self):
        """discount_pct > 40, not >= 40. Exactly 40 must NOT be flagged."""
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_discount_abuse

        ts = datetime.now(timezone.utc)
        rows = [(
            "ORD-BOUND", "USR-DISC",
            1, Decimal("1000.00"), Decimal("40.00"),
            Decimal("1000.00"), Decimal("600.00"),
            "delivered", "north", ts,
        )]
        result = detect_discount_abuse(self._make_df(rows)).collect()
        self.assertEqual(len(result), 0)

    def test_boundary_net_value_exactly_500_not_flagged(self):
        """net_order_value > 500, not >= 500. Exactly 500 must NOT be flagged."""
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_discount_abuse

        ts = datetime.now(timezone.utc)
        rows = [(
            "ORD-VAL500", "USR-DISC",
            1, Decimal("1000.00"), Decimal("50.00"),
            Decimal("1000.00"), Decimal("500.00"),
            "delivered", "north", ts,
        )]
        result = detect_discount_abuse(self._make_df(rows)).collect()
        self.assertEqual(len(result), 0)

    def test_fraud_score_formula(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_discount_abuse

        ts = datetime.now(timezone.utc)
        discount = Decimal("50.00")
        net_val = Decimal("800.00")
        rows = [(
            "ORD-SCORE", "USR-DISC",
            1, Decimal("1000.00"), discount,
            Decimal("1000.00"), net_val,
            "delivered", "north", ts,
        )]
        result = detect_discount_abuse(self._make_df(rows)).collect()
        self.assertEqual(len(result), 1)
        expected_score = (float(discount) / 100.0) * min(1.0, float(net_val) / 1000.0)
        self.assertAlmostEqual(float(result[0]["fraud_score"]), expected_score, places=3)


class TestDetectGeoAnomaly(unittest.TestCase):

    def _make_df(self, user_id, regions, ts=None):
        ts = ts or datetime(2024, 1, 15, 10, 0, 0)
        rows = [
            (
                f"ORD-GEO-{i}", user_id,
                1, Decimal("100.00"), Decimal("0.00"),
                Decimal("100.00"), Decimal("100.00"),
                "delivered", region, ts,
            )
            for i, region in enumerate(regions)
        ]
        return _SPARK.createDataFrame(rows, ORDER_SCHEMA).withWatermark("created_at", "10 minutes")

    def test_flags_user_in_4_plus_regions(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_geo_anomaly

        df = self._make_df("USR-TRAVELER", ["north", "south", "east", "west"])
        result = detect_geo_anomaly(df).collect()
        flagged = [r for r in result if r["user_id"] == "USR-TRAVELER"]
        self.assertGreater(len(flagged), 0)
        self.assertEqual(flagged[0]["fraud_rule"], "GEO_ANOMALY")
        self.assertEqual(flagged[0]["distinct_regions"], 4)

    def test_does_not_flag_user_in_3_regions(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_geo_anomaly

        df = self._make_df("USR-NORMAL", ["north", "south", "east"])
        result = detect_geo_anomaly(df).collect()
        flagged = [r for r in result if r["user_id"] == "USR-NORMAL"]
        self.assertEqual(len(flagged), 0)

    def test_region_list_populated(self):
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../streaming/jobs"))
        from fraud_detection_job import detect_geo_anomaly

        df = self._make_df("USR-ALL", ["north", "south", "east", "west"])
        result = detect_geo_anomaly(df).collect()
        flagged = [r for r in result if r["user_id"] == "USR-ALL"]
        self.assertGreater(len(flagged), 0, "Expected USR-ALL to be flagged")
        self.assertIsNotNone(flagged[0]["region_list"])
        self.assertGreater(len(flagged[0]["region_list"]), 0)


if __name__ == "__main__":
    unittest.main()
