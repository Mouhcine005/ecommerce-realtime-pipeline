"""
Spark Structured Streaming Processor
=====================================
Reads e-commerce events from Kafka, validates schema, and writes to:
  1. Delta Lake at /delta/events (partitioned by date and event_type)
  2. PostgreSQL raw_events table (for dbt transformations)

Runs in Docker via spark-submit on the spark-job container.
"""

import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, when
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# =============================================================================
# Configuration - Environment variables from Docker Compose
# =============================================================================
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "ecommerce")
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")

DELTA_PATH = "/delta/events"
CHECKPOINT_PATH = "/delta/checkpoints/stream_processor"
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
JDBC_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# Event JSON schema enforced on incoming Kafka messages
EVENT_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("timestamp", StringType(), True),
    ]
)


def create_spark_session() -> SparkSession:
    """
    Create SparkSession with Delta Lake extensions enabled.
    Delta and Kafka packages are loaded via spark-submit --packages flag.
    """
    spark = (
        SparkSession.builder.appName("EcommerceStreamProcessor")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_kafka_stream(spark: SparkSession):
    """
    Read JSON events from Kafka and parse into structured DataFrame.
    Malformed records (null user_id or event_type) are dropped.
    """
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = raw_stream.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*")

    cleaned = (
        parsed.withColumn("timestamp", col("timestamp").cast(TimestampType()))
        .withColumn("event_date", to_date(col("timestamp")))
        .withColumn(
            "quantity",
            when(col("quantity").isNull(), 0).otherwise(col("quantity")),
        )
        .filter(col("user_id").isNotNull() & col("event_type").isNotNull())
    )

    return cleaned


def process_batch(batch_df, batch_id: int) -> None:
    """
    ForeachBatch handler: writes each micro-batch to Delta Lake and PostgreSQL.
    Logs record count per batch.
    """
    record_count = batch_df.count()
    print(
        f"[{datetime.now().isoformat()}] Batch {batch_id}: "
        f"Processed {record_count} records"
    )

    if record_count == 0:
        return

    # Write to Delta Lake (append, partitioned by event_date and event_type)
    batch_df.write.format("delta").mode("append").partitionBy(
        "event_date", "event_type"
    ).save(DELTA_PATH)

    # Write to PostgreSQL raw_events table via JDBC
    pg_df = batch_df.select(
        col("user_id"),
        col("event_type"),
        col("product_id"),
        col("product_name"),
        col("category"),
        col("price"),
        col("quantity"),
        col("timestamp").alias("event_timestamp"),
        col("event_date"),
    )

    pg_df.write.jdbc(
        url=JDBC_URL,
        table="raw_events",
        mode="append",
        properties=JDBC_PROPERTIES,
    )


def main() -> None:
    """
    Main entry point: start Structured Streaming query.
    Single query writes to both Delta Lake and PostgreSQL via foreachBatch.
    """
    print("=" * 70)
    print("E-Commerce Spark Stream Processor")
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS} | Topic: {KAFKA_TOPIC}")
    print(f"Delta Lake: {DELTA_PATH}")
    print(f"PostgreSQL: {JDBC_URL}")
    print("=" * 70)

    spark = create_spark_session()
    stream_df = parse_kafka_stream(spark)

    # Apply watermark for late-arriving event handling (1 minute)
    watermarked = stream_df.withWatermark("timestamp", "1 minute")

    # Single streaming query: Delta + PostgreSQL in foreachBatch
    query = (
        watermarked.writeStream.foreachBatch(process_batch)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="15 seconds")
        .start()
    )

    print("[INFO] Streaming query started. Waiting for events...")
    query.awaitTermination()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[FATAL] Stream processor failed: {exc}", file=sys.stderr)
        sys.exit(1)
