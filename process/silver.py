"""Parse, validate, deduplicate, and store Bronze click events in Silver."""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


LAKE_PATH = os.getenv("LAKE_PATH", "/data")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")

ROOT = f"{LAKE_PATH}/bronze_silver"
BRONZE_PATH = f"{ROOT}/bronze"
SILVER_PATH = f"{ROOT}/silver"
DLQ_PATH = f"{ROOT}/dlq"
SILVER_CHECKPOINT = f"{ROOT}/checkpoints/silver"
DLQ_CHECKPOINT = f"{ROOT}/checkpoints/dlq"

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("amount", T.DoubleType()),
    ]
)


def main():
    spark = (
        SparkSession.builder.appName("clickstream-silver")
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

    try:
        bronze_stream = spark.readStream.format("delta").load(BRONZE_PATH)
        parsed = (
            bronze_stream.withColumn(
                "_event", F.from_json(F.col("raw"), EVENT_SCHEMA)
            )
            .select(
                "*",
                F.col("_event.event_id").alias("event_id"),
                F.col("_event.event_time").alias("event_time"),
                F.col("_event.user_id").alias("user_id"),
                F.col("_event.session_id").alias("session_id"),
                F.col("_event.event_type").alias("event_type"),
                F.col("_event.product_id").alias("product_id"),
                F.col("_event.category").alias("category"),
                F.col("_event.country").alias("country"),
                F.col("_event.amount").alias("amount"),
            )
            .drop("_event")
        )

        required_fields_present = (
            F.col("event_id").isNotNull()
            & (F.length(F.trim(F.col("event_id"))) > 0)
            & F.col("event_time").isNotNull()
            & F.col("user_id").isNotNull()
            & (F.length(F.trim(F.col("user_id"))) > 0)
        )
        supported_event_type = F.col("event_type").isin(
            "view", "add_to_cart", "purchase"
        )
        valid_purchase_amount = (F.col("event_type") != "purchase") | (
            F.col("amount").isNotNull() & (F.col("amount") > 0)
        )
        classified = parsed.withColumn(
            "_is_valid",
            F.coalesce(
                required_fields_present
                & supported_event_type
                & valid_purchase_amount,
                F.lit(False),
            ),
        )

        invalid = (
            classified.filter(~F.col("_is_valid"))
            .withColumn(
                "invalid_reason",
                F.when(
                    F.col("event_id").isNull()
                    | (F.length(F.trim(F.col("event_id"))) == 0),
                    "invalid_json_or_missing_event_id",
                )
                .when(
                    F.col("event_time").isNull(),
                    "missing_or_invalid_event_time",
                )
                .when(
                    F.col("user_id").isNull()
                    | (F.length(F.trim(F.col("user_id"))) == 0),
                    "missing_user_id",
                )
                .when(
                    F.col("event_type").isNull()
                    | ~F.col("event_type").isin(
                        "view", "add_to_cart", "purchase"
                    ),
                    "unsupported_event_type",
                )
                .when(
                    (F.col("event_type") == "purchase")
                    & (F.col("amount").isNull() | (F.col("amount") <= 0)),
                    "missing_or_invalid_purchase_amount",
                )
                .otherwise("invalid_event"),
            )
            .select(
                "raw",
                "invalid_reason",
                "kafka_key",
                "kafka_timestamp",
                "kafka_partition",
                "kafka_offset",
                "_ingested_at",
                "ingest_date",
            )
        )

        valid_events = (
            classified.filter(F.col("_is_valid"))
            .withWatermark("event_time", "5 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
            .select(
                "event_id",
                "event_time",
                "user_id",
                "session_id",
                "event_type",
                "product_id",
                "category",
                "country",
                "amount",
                F.to_date("event_time").alias("event_date"),
                "_ingested_at",
                "kafka_timestamp",
                "kafka_partition",
                "kafka_offset",
            )
        )

        dlq_query = (
            invalid.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", DLQ_CHECKPOINT)
            .partitionBy("ingest_date")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .queryName("clickstream_silver_dlq")
            .start(DLQ_PATH)
        )
        silver_query = (
            valid_events.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", SILVER_CHECKPOINT)
            .partitionBy("event_date")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .queryName("clickstream_silver")
            .start(SILVER_PATH)
        )
        print(f"Silver streaming from {BRONZE_PATH} to {SILVER_PATH}")
        print(f"Invalid events are written to {DLQ_PATH}")
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping Silver and DLQ streams.")
    finally:
        for query in list(spark.streams.active):
            if query.name in {"clickstream_silver", "clickstream_silver_dlq"}:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
