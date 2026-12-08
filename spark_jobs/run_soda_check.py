import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from soda.scan import Scan


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-date", required=True)
    args = parser.parse_args()

    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    bucket = os.getenv("BUCKET_NAME", "fleet-lakehouse")

    spark = (
        SparkSession.builder.appName("FleetSodaQualityGate")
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

    df = spark.read.parquet(f"s3a://{bucket}/silver/telemetry").filter(col("event_date") == args.target_date)

    scan = Scan()
    scan.set_scan_definition_name("fleet_silver_scan")
    scan.set_data_source_name("spark_lakehouse")
    scan.add_spark_session(spark)
    scan.add_sodacl_yaml_file("/opt/spark/work-dir/soda/checks.yml")
    scan.assign_spark_df(df, "silver_telemetry")
    scan.execute()

    print(scan.get_logs_text())
    if scan.has_check_failures():
        raise ValueError(f"Soda quality check failed for {args.target_date}")


if __name__ == "__main__":
    main()