"""Stream raw click events from Kafka into the Bronze Delta table."""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "clicks")
LAKE_PATH = os.getenv("LAKE_PATH", "/data")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")

ROOT = f"{LAKE_PATH}/bronze_silver"
BRONZE_PATH = f"{ROOT}/bronze"
BRONZE_CHECKPOINT = f"{ROOT}/checkpoints/bronze"


def main():
    spark = (
        SparkSession.builder.appName("clickstream-bronze")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    query = None
    try:
        kafka_events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "latest")
            .load()
            .select(
                F.col("key").cast("string").alias("kafka_key"),
                F.col("value").cast("string").alias("raw"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.col("partition").cast("int").alias("kafka_partition"),
                F.col("offset").cast("long").alias("kafka_offset"),
            )
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("ingest_date", F.to_date("_ingested_at"))
        )

        query = (
            kafka_events.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", BRONZE_CHECKPOINT)
            .partitionBy("ingest_date")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .queryName("clickstream_bronze")
            .start(BRONZE_PATH)
        )
        print(
            f"Bronze streaming from {KAFKA_TOPIC} at {KAFKA_BOOTSTRAP}; "
            f"writing to {BRONZE_PATH}"
        )
        query.awaitTermination()
    except KeyboardInterrupt:
        print("Stopping Bronze stream.")
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
