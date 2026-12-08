from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="fleet_telemetry_lakehouse_etl",
    default_args=DEFAULT_ARGS,
    description="Bronze -> Silver -> Soda Quality Gate -> Gold fleet telemetry pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["portfolio", "kafka", "spark", "soda"],
) as dag:
    # Uses Airflow logical date ({{ ds }}) so backfills target exact historical partitions
    target_date = "{{ ds }}"

    bronze_ingest = BashOperator(
        task_id="bronze_kafka_to_minio",
        bash_command="python3 /opt/spark/work-dir/spark_jobs/bronze_ingest.py --batch-seconds 15",
    )

    silver_transform = BashOperator(
        task_id="silver_clean_and_dedup",
        bash_command=f"python3 /opt/spark/work-dir/spark_jobs/silver_transform.py --target-date {target_date}",
    )

    soda_quality_gate = BashOperator(
        task_id="soda_silver_quality_gate",
        bash_command=f"python3 /opt/spark/work-dir/spark_jobs/run_soda_check.py --target-date {target_date}",
    )

    gold_aggregates = BashOperator(
        task_id="gold_daily_vehicle_metrics",
        bash_command=f"python3 /opt/spark/work-dir/spark_jobs/gold_aggregates.py --target-date {target_date}",
    )

    bronze_ingest >> silver_transform >> soda_quality_gate >> gold_aggregates