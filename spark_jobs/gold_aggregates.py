import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, lit, max as spark_max, round as spark_round, sum as spark_sum


def build_spark() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return (
        SparkSession.builder.appName("FleetGoldAggregates")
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
    silver_path = f"s3a://{bucket}/silver/telemetry"
    gold_path = f"s3a://{bucket}/gold/daily_vehicle_metrics"

    silver_day_df = spark.read.parquet(silver_path).filter(col("event_date") == args.target_date)

    gold_df = (
        silver_day_df.groupBy("event_date", "vehicle_id", "route_id")
        .agg(
            count("*").alias("telemetry_pings"),
            spark_round(avg("speed_kmh"), 2).alias("avg_speed_kmh"),
            spark_max("engine_temp_c").alias("max_engine_temp_c"),
            spark_round(avg("fuel_level_pct"), 2).alias("avg_fuel_pct"),
            spark_sum(col("delivery_delay_min")).alias("total_delay_min"),
            spark_round(spark_sum(col("speed_kmh") * lit(1.5 / 3600.0)), 3).alias("est_distance_km"),
        )
    )

    gold_df.write.mode("overwrite").partitionBy("event_date").parquet(gold_path)


if __name__ == "__main__":
    main()