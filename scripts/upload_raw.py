"""Upload the raw taxi data to the bucket expected by the Airflow DAG."""

import os
from pathlib import Path

import boto3


def main() -> None:
    bucket = os.environ["S3_BUCKET_NAME"]
    access_key = os.getenv("S3_ACCESS_KEY_ID") or os.environ["AWS_ACCESS_KEY_ID"]
    secret_key = os.getenv("S3_SECRET_ACCESS_KEY") or os.environ["AWS_SECRET_ACCESS_KEY"]
    endpoint = os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net")
    path = Path(__file__).resolve().parents[1] / "src" / "uber.csv"
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    client.upload_file(str(path), bucket, "taxi/raw/uber.csv")
    size = client.head_object(Bucket=bucket, Key="taxi/raw/uber.csv")["ContentLength"]
    print(f"Uploaded {size} bytes to s3://{bucket}/taxi/raw/uber.csv")


if __name__ == "__main__":
    main()
