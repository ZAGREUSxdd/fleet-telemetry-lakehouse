import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date


def build_spark() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return (
        SparkSession.builder.appName("FleetBronzeIngest")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4",
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.timeout", "5000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "2")
        .config("spark.hadoop.fs.s3a.retry.interval", "1000")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-seconds", type=int, default=15)
    args = parser.parse_args()

    spark = build_spark()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    raw_topic = os.getenv("RAW_TOPIC", "fleet.telemetry.raw")
    bucket = os.getenv("BUCKET_NAME", "fleet-lakehouse")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", raw_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    bronze_df = (
        kafka_df.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS raw_json", "timestamp AS kafka_ts")
        .withColumn("ingested_at", current_timestamp())
        .withColumn("event_date", to_date(col("kafka_ts")))
    )

    query = (
        bronze_df.writeStream.format("parquet")
        .option("path", f"s3a://{bucket}/bronze/telemetry")
        .option("checkpointLocation", "/tmp/checkpoints/bronze_telemetry")
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime=f"{args.batch_seconds} seconds")
        .start()
    )

    query.awaitTermination(timeout=45)
    query.stop()


if __name__ == "__main__":
    main()