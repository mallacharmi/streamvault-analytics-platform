"""
streaming/jobs/events_stream_job.py
Reads from Kafka sv.user_events.raw, parses events, computes session-level
aggregations, and writes to PostgreSQL.
"""

import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType, MapType,
    StringType, StructField, StructType, TimestampType
)

from utils.spark_session import get_spark_session
from utils.audit_logger import log_pipeline_start, log_pipeline_success, log_pipeline_failure

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "sv.user_events.raw"
CONSUMER_GROUP = "streamvault-events-consumer"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamvault_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sv_pass")
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("properties", StringType(), True),  # JSON string
])

PROPERTIES_SCHEMA = StructType([
    StructField("referrer", StringType(), True),
    StructField("load_time_ms", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("query", StringType(), True),
    StructField("results_count", IntegerType(), True),
    StructField("cart_value", DoubleType(), True),
])


def parse_event_properties(df: DataFrame) -> DataFrame:
    """
    Extracts fields from 'properties' JSONB column based on event_type.
    Returns DataFrame with additional columns:
        prop_referrer, prop_load_time_ms, prop_product_name,
        prop_category, prop_price, prop_query,
        prop_results_count, prop_cart_value
    Missing fields for an event_type should be null.
    """
    props = F.from_json(F.col("properties"), PROPERTIES_SCHEMA)

    df = (
        df
        .withColumn("_props", props)
        .withColumn("prop_referrer",      F.col("_props.referrer"))
        .withColumn("prop_load_time_ms",  F.col("_props.load_time_ms"))
        .withColumn("prop_product_name",  F.col("_props.product_name"))
        .withColumn("prop_category",      F.col("_props.category"))
        .withColumn("prop_price",         F.col("_props.price"))
        .withColumn("prop_query",         F.col("_props.query"))
        .withColumn("prop_results_count", F.col("_props.results_count"))
        .withColumn("prop_cart_value",    F.col("_props.cart_value"))
        .drop("_props")
    )
    return df


def compute_session_metrics(df: DataFrame) -> DataFrame:
    """
    Groups by session_id with watermark-aware aggregation.
    Watermark: 15 minutes on event_timestamp.
    Window: session window with gap duration of 30 minutes.

    Aggregates per session:
        - session_start: min(event_timestamp)
        - session_end: max(event_timestamp)
        - session_duration_seconds: unix timestamp difference
        - total_events: count(*)
        - unique_products_viewed: count distinct product_id
          where event_type in ('product_view', 'add_to_cart')
        - reached_checkout: boolean, true if 'checkout_start' in session
        - converted: boolean, true if 'purchase' in session
        - cart_abandonment: reached_checkout AND NOT converted
    """
    df_watermarked = df.withWatermark("event_timestamp", "15 minutes")

    session_metrics = (
        df_watermarked
        .groupBy(
            F.session_window(F.col("event_timestamp"), "30 minutes"),
            F.col("session_id"),
        )
        .agg(
            F.min("event_timestamp").alias("session_start"),
            F.max("event_timestamp").alias("session_end"),
            F.count("*").alias("total_events"),
            F.countDistinct(
                F.when(
                    F.col("event_type").isin("product_view", "add_to_cart"),
                    F.col("product_id")
                )
            ).alias("unique_products_viewed"),
            F.max(
                F.when(F.col("event_type") == "checkout_start", F.lit(True)).otherwise(F.lit(False))
            ).cast(BooleanType()).alias("reached_checkout"),
            F.max(
                F.when(F.col("event_type") == "purchase", F.lit(True)).otherwise(F.lit(False))
            ).cast(BooleanType()).alias("converted"),
        )
        .withColumn(
            "session_duration_seconds",
            (F.unix_timestamp("session_end") - F.unix_timestamp("session_start")).cast(DoubleType())
        )
        .withColumn(
            "cart_abandonment",
            (F.col("reached_checkout") & ~F.col("converted")).cast(BooleanType())
        )
        .select(
            "session_id",
            "session_start",
            "session_end",
            "session_duration_seconds",
            "total_events",
            "unique_products_viewed",
            "reached_checkout",
            "converted",
            "cart_abandonment",
        )
    )
    return session_metrics


def write_sessions_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink: write session metrics to raw.session_metrics."""
    if batch_df.isEmpty():
        return

    batch_df.write.jdbc(
        url=JDBC_URL,
        table="raw.session_metrics",
        mode="append",
        properties={
            "user": POSTGRES_USER,
            "password": POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver",
        },
    )


def main():
    spark = get_spark_session("StreamVault-EventsStream")
    run_id = log_pipeline_start("events_stream_job", date.today())

    try:
        raw_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("kafka.group.id", CONSUMER_GROUP)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        parsed_df = (
            raw_df.select(
                F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"),
                F.col("topic").alias("kafka_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
            )
            .select("data.*", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp")
        )

        enriched_df = parse_event_properties(parsed_df)
        session_df = compute_session_metrics(enriched_df)

        session_query = (
            session_df.writeStream
            .foreachBatch(write_sessions_to_postgres)
            .outputMode("update")
            .option("checkpointLocation", "/tmp/spark-checkpoints/events-sessions")
            .start()
        )

        spark.streams.awaitAnyTermination()
        log_pipeline_success(run_id, 0)

    except Exception as e:
        log_pipeline_failure(run_id, str(e))
        raise


if __name__ == "__main__":
    main()
