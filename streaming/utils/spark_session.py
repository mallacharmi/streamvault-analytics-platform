"""
streaming/utils/spark_session.py
Reusable SparkSession factory for the StreamVault platform.
"""

import os
from pyspark.sql import SparkSession


def get_spark_session(app_name: str, config_overrides: dict = None) -> SparkSession:
    """
    Returns a configured SparkSession with:
    - Kafka connector JARs configured
    - PostgreSQL JDBC driver configured
    - Delta Lake support enabled
    - Log level set to WARN
    - config_overrides applied last (allow caller to override defaults)
    """
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config(
            "spark.jars.packages",
            ",".join([
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
                "org.postgresql:postgresql:42.6.0",
                "io.delta:delta-spark_2.12:3.0.0",
                "org.apache.hadoop:hadoop-aws:3.3.4",
                "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            ])
        )
        # Delta Lake extension
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # MinIO / S3A configuration
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{minio_endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Streaming performance
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        # Shuffle partitions (lower for streaming)
        .config("spark.sql.shuffle.partitions", "10")
    )

    if config_overrides:
        for key, value in config_overrides.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
