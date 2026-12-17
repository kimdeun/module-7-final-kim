"""Hourly S3-to-S3 preparation of taxi trips for ClearML experiments."""

import logging
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.operators.python import get_current_context
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from src.data_pipeline import transform_taxi_data


RAW_KEY = "taxi/raw/uber.csv"
PROCESSED_KEY = "taxi/processed/uber.csv"
DATA_DIR = Path("/opt/airflow/data")


@dag(
    dag_id="final_task_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "mlops"],
)
def final_task_dag():
    @task
    def load_data() -> str:
        bucket = BaseHook.get_connection("taxi_s3").extra_dejson.get("bucket")
        if not bucket:
            raise ValueError("Set bucket in the taxi_s3 Airflow connection extras")
        run_id = get_current_context()["run_id"].replace(":", "_").replace("+", "_")
        run_dir = DATA_DIR / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        path = run_dir / "uber_raw.csv"
        S3Hook(aws_conn_id="taxi_s3").get_conn().download_file(
            bucket, RAW_KEY, str(path)
        )
        logging.info("Downloaded s3://%s/%s to %s", bucket, RAW_KEY, path)
        return str(path)

    @task
    def validate_transform(raw_path: str) -> str:
        import pandas as pd

        raw = pd.read_csv(raw_path)
        processed = transform_taxi_data(raw)
        path = Path(raw_path).parent / "uber_processed.csv"
        processed.to_csv(path, index=False)
        logging.info(
            "Validated and transformed %s of %s trips; saved %s",
            len(processed), len(raw), path,
        )
        return str(path)

    @task
    def save_to_s3(processed_path: str) -> str:
        bucket = BaseHook.get_connection("taxi_s3").extra_dejson.get("bucket")
        if not bucket:
            raise ValueError("Set bucket in the taxi_s3 Airflow connection extras")
        hook = S3Hook(aws_conn_id="taxi_s3")
        hook.load_file(
            filename=processed_path,
            key=PROCESSED_KEY,
            bucket_name=bucket,
            replace=True,
        )
        uri = f"s3://{bucket}/{PROCESSED_KEY}"
        logging.info("Uploaded prepared dataset: %s", uri)
        return uri

    save_to_s3(validate_transform(load_data()))


final_task_dag()
