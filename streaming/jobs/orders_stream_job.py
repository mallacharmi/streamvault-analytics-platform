"""
streaming/jobs/orders_stream_job.py
Reads from Kafka sv.orders.raw, enriches data, computes windowed aggregations,
and writes to PostgreSQL and MinIO.

FIX: outputMode for Parquet sink changed from "update" to "append".
     Parquet file sinks only support append mode in Spark Structured Streaming.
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
KAFKA_TOPIC = "sv.orders.raw"
CONSUMER_GROUP = "streamvault-orders-consumer"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamvault_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sv_pass")
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

MINIO_OUTPUT_PATH = "s3a://streamvault/streaming/order_metrics/"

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


def parse_kafka_message(df: DataFrame, schema: StructType) -> DataFrame:
    """
    Takes raw Kafka DataFrame (with 'value' as binary column).
    Parses JSON value using provided schema.
    Returns DataFrame with parsed columns + kafka metadata columns:
    kafka_topic, kafka_partition, kafka_offset, kafka_timestamp.
    """
    parsed = df.select(
        F.from_json(F.col("value").cast("string"), schema).alias("data"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select(
        "data.*",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
    return parsed


def calculate_order_value(df: DataFrame) -> DataFrame:
    """
    Adds column 'gross_order_value': quantity * unit_price
    Adds column 'net_order_value': gross_order_value * (1 - discount_pct/100)
    Returns enriched DataFrame.
    """
    df = df.withColumn(
        "gross_order_value",
        (F.col("quantity") * F.col("unit_price")).cast(DecimalType(14, 2))
    )
    df = df.withColumn(
        "net_order_value",
        (F.col("gross_order_value") * (1 - F.col("discount_pct") / 100.0)).cast(DecimalType(14, 4))
    )
    return df


def classify_order_size(df: DataFrame) -> DataFrame:
    """
    Adds column 'order_size_bucket' based on net_order_value:
        < 50       → 'micro'
        50–200     → 'small'
        200–1000   → 'medium'
        1000–5000  → 'large'
        >= 5000    → 'whale'
    Returns enriched DataFrame.
    """
    df = df.withColumn(
        "order_size_bucket",
        F.when(F.col("net_order_value") < 50, "micro")
         .when(F.col("net_order_value") < 200, "small")
         .when(F.col("net_order_value") < 1000, "medium")
         .when(F.col("net_order_value") < 5000, "large")
         .otherwise("whale")
    )
    return df


def compute_windowed_order_metrics(df: DataFrame) -> DataFrame:
    """
    Groups by: window(created_at, '5 minutes'), region, order_size_bucket
    Aggregates:
        - total_orders: count of order_id
        - total_gross_value: sum of gross_order_value
        - total_net_value: sum of net_order_value
        - avg_discount_pct: avg of discount_pct
        - cancelled_orders: count where order_status == 'cancelled'
    Returns aggregated DataFrame with columns:
        window_start, window_end, region, order_size_bucket,
        total_orders, total_gross_value, total_net_value,
        avg_discount_pct, cancelled_orders
    """
    windowed = (
        df.groupBy(
            F.window(F.col("created_at"), "5 minutes"),
            F.col("region"),
            F.col("order_size_bucket"),
        )
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("gross_order_value").alias("total_gross_value"),
            F.sum("net_order_value").alias("total_net_value"),
            F.avg("discount_pct").alias("avg_discount_pct"),
            F.count(
                F.when(F.col("order_status") == "cancelled", F.col("order_id"))
            ).alias("cancelled_orders"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("region"),
            F.col("order_size_bucket"),
            F.col("total_orders"),
            F.col("total_gross_value"),
            F.col("total_net_value"),
            F.col("avg_discount_pct"),
            F.col("cancelled_orders"),
        )
    )
    return windowed


def write_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink: write parsed orders to raw.orders PostgreSQL table."""
    if batch_df.isEmpty():
        return

    cols_to_write = [
        "order_id", "user_id", "product_id", "quantity", "unit_price",
        "discount_pct", "order_status", "region", "created_at", "source_topic"
    ]
    write_df = batch_df.select(cols_to_write)

    write_df.write.jdbc(
        url=JDBC_URL,
        table="raw.orders",
        mode="append",
        properties={
            "user": POSTGRES_USER,
            "password": POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver",
        },
    )


def main():
    spark = get_spark_session("StreamVault-OrdersStream")
    run_id = log_pipeline_start("orders_stream_job", date.today())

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

        parsed_df = parse_kafka_message(raw_df, ORDER_SCHEMA)
        parsed_df = parsed_df.withWatermark("created_at", "10 minutes")
        enriched_df = calculate_order_value(parsed_df)
        enriched_df = classify_order_size(enriched_df)

        # Raw sink — write parsed orders to PostgreSQL
        raw_query = (
            enriched_df.writeStream
            .foreachBatch(write_to_postgres)
            .outputMode("append")
            .option("checkpointLocation", "/tmp/spark-checkpoints/orders-raw")
            .start()
        )

        # Aggregated windowed metrics — FIX: was "update", Parquet requires "append"
        metrics_df = compute_windowed_order_metrics(enriched_df)

        metrics_query = (
            metrics_df.writeStream
            .format("parquet")
            .option("path", MINIO_OUTPUT_PATH)
            .option("checkpointLocation", "/tmp/spark-checkpoints/orders-metrics")
            .outputMode("append")  # FIX: changed from "update" — Parquet sink requires append mode
            .partitionBy("region")
            .start()
        )

        spark.streams.awaitAnyTermination()
        log_pipeline_success(run_id, 0)

    except Exception as e:
        log_pipeline_failure(run_id, str(e))
        raise


if __name__ == "__main__":
    main()
