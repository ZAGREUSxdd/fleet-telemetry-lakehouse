import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, row_number, to_date, to_timestamp
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

TELEMETRY_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("vehicle_id", StringType(), False),
    StructField("route_id", StringType(), True),
    StructField("event_timestamp", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("engine_temp_c", DoubleType(), True),
    StructField("fuel_level_pct", DoubleType(), True),
    StructField("delivery_delay_min", IntegerType(), True),
])


def build_spark() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return (
        SparkSession.builder.appName("FleetSilverTransform")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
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
    parser.add_argument("--target-date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()

    spark = build_spark()
    bucket = os.getenv("BUCKET_NAME", "fleet-lakehouse")
    bronze_path = f"s3a://{bucket}/bronze/telemetry"
    silver_path = f"s3a://{bucket}/silver/telemetry"

    raw_df = spark.read.parquet(bronze_path)

    parsed_df = (
        raw_df.withColumn("payload", from_json(col("raw_json"), TELEMETRY_SCHEMA))
        .select(
            col("payload.event_id").alias("event_id"),
            col("payload.vehicle_id").alias("vehicle_id"),
            col("payload.route_id").alias("route_id"),
            to_timestamp(col("payload.event_timestamp")).alias("event_ts"),
            col("ingested_at"),
            col("payload.latitude").alias("latitude"),
            col("payload.longitude").alias("longitude"),
            col("payload.speed_kmh").alias("speed_kmh"),
            col("payload.engine_temp_c").alias("engine_temp_c"),
            col("payload.fuel_level_pct").alias("fuel_level_pct"),
            col("payload.delivery_delay_min").alias("delivery_delay_min"),
        )
        .withColumn("event_date", to_date(col("event_ts")))
        .filter(col("event_date") == args.target_date)
        .filter(col("event_id").isNotNull() & col("vehicle_id").isNotNull() & col("event_ts").isNotNull())
        .filter((col("speed_kmh") >= 0) & (col("speed_kmh") <= 180))
        .filter((col("fuel_level_pct") >= 0) & (col("fuel_level_pct") <= 100))
    )

    dedup_window = Window.partitionBy("event_id").orderBy(col("ingested_at").desc())
    silver_df = (
        parsed_df.withColumn("rn", row_number().over(dedup_window))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    silver_df.write.mode("overwrite").partitionBy("event_date").parquet(silver_path)


if __name__ == "__main__":
    main()