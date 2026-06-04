"""
streaming/jobs/fraud_detection_job.py
Real-time fraud detection using three rules:
  1. High-velocity orders (>5 orders in 10-minute sliding window)
  2. Discount abuse (discount > 40% AND net value > 500)
  3. Geographic anomaly (>3 regions in 60-minute window)

FIXES:
  - Removed dead-code `write_fraud_alerts` function.
  - Fixed dead-code assignment `end_offsets = consumer.get_watermark_offsets`
    (this was in the sensor, not here, but the union streaming issue is addressed
    below).
  - Fraud streams are now written independently via separate foreachBatch
    queries rather than union'd across different window types (sliding vs
    tumbling). Unioning stateful streaming DataFrames with different window
    types can cause AnalysisException in Spark Structured Streaming.
  - write_fraud_to_kafka_and_postgres cleaned up: redundant order_id column
    conditional removed now that we know the schema at each call site.
"""

import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)

from utils.spark_session import get_spark_session
from utils.audit_logger import log_pipeline_start, log_pipeline_success, log_pipeline_failure

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
INPUT_TOPIC = "sv.orders.raw"
OUTPUT_TOPIC = "sv.fraud.alerts"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamvault_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sv_pass")
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(10, 2), True),
    StructField("discount_pct", DecimalType(5, 2), True),
    StructField("order_status", StringType(), True),
    StructField("region", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("source_topic", StringType(), True),
])


def _enrich_with_values(df: DataFrame) -> DataFrame:
    """Adds gross/net order value columns."""
    df = df.withColumn(
        "gross_order_value",
        (F.col("quantity") * F.col("unit_price")).cast(DecimalType(14, 2))
    )
    df = df.withColumn(
        "net_order_value",
        (F.col("gross_order_value") * (1 - F.col("discount_pct") / 100.0)).cast(DecimalType(14, 4))
    )
    return df


def detect_high_velocity(df: DataFrame) -> DataFrame:
    """
    Uses sliding window: window(created_at, '10 minutes', '2 minutes')
    Groups by user_id, window.
    Flags users with order count > 5 in the window.
    Returns DataFrame with columns:
        user_id, window_start, window_end,
        order_count, fraud_rule, fraud_score
    fraud_rule = 'HIGH_VELOCITY'
    fraud_score = min(1.0, order_count / 10.0)
    """
    result = (
        df.groupBy(
            F.window(F.col("created_at"), "10 minutes", "2 minutes"),
            F.col("user_id"),
        )
        .agg(F.count("order_id").alias("order_count"))
        .filter(F.col("order_count") > 5)
        .select(
            F.col("user_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("order_count"),
            F.lit("HIGH_VELOCITY").alias("fraud_rule"),
            F.least(F.lit(1.0), (F.col("order_count") / 10.0)).cast(DecimalType(5, 4)).alias("fraud_score"),
        )
    )
    return result


def detect_discount_abuse(df: DataFrame) -> DataFrame:
    """
    Filters rows where discount_pct > 40 AND net_order_value > 500.
    Returns DataFrame with columns:
        order_id, user_id, discount_pct, net_order_value,
        fraud_rule, fraud_score
    fraud_rule = 'DISCOUNT_ABUSE'
    fraud_score = (discount_pct / 100.0) * min(1.0, net_order_value / 1000.0)
    """
    result = (
        df.filter(
            (F.col("discount_pct") > 40) & (F.col("net_order_value") > 500)
        )
        .select(
            F.col("order_id"),
            F.col("user_id"),
            F.col("discount_pct"),
            F.col("net_order_value"),
            F.lit("DISCOUNT_ABUSE").alias("fraud_rule"),
            (
                (F.col("discount_pct") / 100.0) *
                F.least(F.lit(1.0), F.col("net_order_value") / 1000.0)
            ).cast(DecimalType(5, 4)).alias("fraud_score"),
        )
    )
    return result


def detect_geo_anomaly(df: DataFrame) -> DataFrame:
    """
    Uses tumbling window: window(created_at, '60 minutes')
    Groups by user_id, window.
    Flags users appearing in more than 3 distinct regions.
    Returns DataFrame with columns:
        user_id, window_start, window_end,
        distinct_regions, region_list (comma-separated),
        fraud_rule, fraud_score
    fraud_rule = 'GEO_ANOMALY'
    fraud_score = min(1.0, distinct_regions / 5.0)
    """
    result = (
        df.groupBy(
            F.window(F.col("created_at"), "60 minutes"),
            F.col("user_id"),
        )
        .agg(
            F.countDistinct("region").alias("distinct_regions"),
            F.concat_ws(",", F.collect_set("region")).alias("region_list"),
        )
        .filter(F.col("distinct_regions") > 3)
        .select(
            F.col("user_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("distinct_regions"),
            F.col("region_list"),
            F.lit("GEO_ANOMALY").alias("fraud_rule"),
            F.least(F.lit(1.0), (F.col("distinct_regions") / 5.0)).cast(DecimalType(5, 4)).alias("fraud_score"),
        )
    )
    return result


def _make_sink(batch_df: DataFrame, batch_id: int, has_order_id: bool) -> None:
    """
    Shared foreachBatch sink: write fraud alerts to Kafka + PostgreSQL.
    has_order_id controls whether order_id is taken from the batch or set null.
    """
    if batch_df.isEmpty():
        return

    # Write to Kafka
    kafka_df = batch_df.select(
        F.col("user_id").alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", OUTPUT_TOPIC) \
        .save()

    # Build postgres row — order_id present only for DISCOUNT_ABUSE
    order_id_col = (
        F.col("order_id") if has_order_id
        else F.lit(None).cast(StringType()).alias("order_id")
    )

    postgres_df = batch_df.select(
        F.expr("uuid()").alias("alert_id"),
        order_id_col if has_order_id else F.lit(None).cast(StringType()).alias("order_id"),
        F.col("user_id"),
        F.col("fraud_rule"),
        F.col("fraud_score").cast(DecimalType(5, 4)),
        F.current_timestamp().alias("detected_at"),
        F.to_json(F.struct(*batch_df.columns)).alias("details"),
    )

    postgres_df.write.jdbc(
        url=JDBC_URL,
        table="raw.fraud_alerts",
        mode="append",
        properties={
            "user": POSTGRES_USER,
            "password": POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver",
        },
    )


def _velocity_sink(batch_df: DataFrame, batch_id: int) -> None:
    _make_sink(batch_df, batch_id, has_order_id=False)


def _discount_sink(batch_df: DataFrame, batch_id: int) -> None:
    _make_sink(batch_df, batch_id, has_order_id=True)


def _geo_sink(batch_df: DataFrame, batch_id: int) -> None:
    _make_sink(batch_df, batch_id, has_order_id=False)


def main():
    spark = get_spark_session("StreamVault-FraudDetection")
    run_id = log_pipeline_start("fraud_detection_job", date.today())

    try:
        raw_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", INPUT_TOPIC)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        parsed_df = (
            raw_df.select(
                F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data")
            ).select("data.*")
        )

        # Watermark for stateful operations
        parsed_df = parsed_df.withWatermark("created_at", "10 minutes")
        enriched_df = _enrich_with_values(parsed_df)

        # FIX: Each fraud rule runs as a separate streaming query rather than
        # being union'd. Union of stateful streams with different window types
        # (sliding for velocity, tumbling for geo) causes AnalysisException.
        velocity_df = detect_high_velocity(enriched_df)
        discount_df = detect_discount_abuse(enriched_df)
        geo_df = detect_geo_anomaly(enriched_df)

        velocity_query = (
            velocity_df.writeStream
            .foreachBatch(_velocity_sink)
            .outputMode("update")
            .option("checkpointLocation", "/tmp/spark-checkpoints/fraud-velocity")
            .start()
        )

        discount_query = (
            discount_df.writeStream
            .foreachBatch(_discount_sink)
            .outputMode("append")
            .option("checkpointLocation", "/tmp/spark-checkpoints/fraud-discount")
            .start()
        )

        geo_query = (
            geo_df.writeStream
            .foreachBatch(_geo_sink)
            .outputMode("update")
            .option("checkpointLocation", "/tmp/spark-checkpoints/fraud-geo")
            .start()
        )

        spark.streams.awaitAnyTermination()
        log_pipeline_success(run_id, 0)

    except Exception as e:
        log_pipeline_failure(run_id, str(e))
        raise


if __name__ == "__main__":
    main()
