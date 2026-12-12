"""PySpark Structured Streaming job for Kafka -> AI CTR Scoring -> Bronze Parquet & Redis.

Run on Spark cluster:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 stream_etl/spark_streaming.py
"""

from __future__ import annotations

import os
from config import BRONZE_DIR, DATA_DIR, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC


def run_spark_stream() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    spark = (
        SparkSession.builder.appName("AdPulse-StreamETL")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_ts", DoubleType(), False),
        StructField("campaign_id", StringType(), False),
        StructField("campaign_name", StringType(), True),
        StructField("h3_index", StringType(), False),
        StructField("city", StringType(), True),
        StructField("site_category", StringType(), True),
        StructField("banner_pos", IntegerType(), True),
        StructField("device_type", IntegerType(), True),
        StructField("bid_usd", DoubleType(), True),
        StructField("cost_usd", DoubleType(), True),
        StructField("is_click", IntegerType(), True),
        StructField("is_conversion", IntegerType(), True),
    ])

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_df.select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("dt", F.to_date(F.col("ingest_ts")))
    )

    checkpoint_dir = str(DATA_DIR / "checkpoints" / "spark_bronze")
    query = (
        parsed_df.writeStream.format("parquet")
        .option("path", str(BRONZE_DIR))
        .option("checkpointLocation", checkpoint_dir)
        .partitionBy("dt")
        .trigger(processingTime="2 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    run_spark_stream()
