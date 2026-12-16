"""ClearML pipeline: parallel taxi-fare experiments and best-model export."""

import os

from clearml import PipelineController


ENDPOINT = os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net")
BUCKET = os.getenv("S3_BUCKET_NAME", "")
PROCESSED_KEY = "taxi/processed/uber.csv"
REPOSITORY = "https://mlops-rc.gitlab.yandexcloud.net/s12563546/module-7-final-kim.git"
PACKAGES = [
    "clearml[s3]==2.0.2",
    "boto3>=1.35,<2",
    "pandas>=2.2,<3",
    "numpy>=2.2,<3",
    "scikit-learn>=1.6,<2",
    "joblib>=1.4,<2",
]


def load_data(bucket: str, processed_key: str, endpoint: str) -> str:
    """Read the Airflow output from S3 and return its URI to downstream steps."""
    import io

    import boto3
    import pandas as pd

    client = boto3.client("s3", endpoint_url=endpoint)
    body = client.get_object(Bucket=bucket, Key=processed_key)["Body"].read()
    frame = pd.read_csv(io.BytesIO(body))
    if frame.empty or "fare_amount" not in frame:
        raise ValueError("Airflow output is empty or has no target column")
    print(f"Loaded {len(frame)} prepared trips from s3://{bucket}/{processed_key}")
    return f"s3://{bucket}/{processed_key}"


def train_models(
    dataset_uri: str,
    model_name: str,
    n_estimators: int,
    learning_rate: float,
    bucket: str,
    endpoint: str,
) -> tuple[float, str]:
    """Train one candidate, log held-out RMSE and upload its artifact."""
    import io
    import tempfile
    from pathlib import Path
    from urllib.parse import urlparse

    import boto3
    import joblib
    import numpy as np
    import pandas as pd
    from clearml import Task
    from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
    from sklearn.metrics import mean_squared_error
    from sklearn.model_selection import train_test_split

    parsed = urlparse(dataset_uri)
    client = boto3.client("s3", endpoint_url=endpoint)
    body = client.get_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))["Body"].read()
    data = pd.read_csv(io.BytesIO(body))
    features = data.drop(columns=["fare_amount"])
    target = data["fare_amount"]
    x_train, x_test, y_train, y_test = train_test_split(
        features, target, test_size=0.2, random_state=42
    )
    if model_name == "hist_gradient_boosting":
        model = HistGradientBoostingRegressor(
            max_iter=n_estimators, learning_rate=learning_rate, random_state=42
        )
    elif model_name == "random_forest":
        model = RandomForestRegressor(
            n_estimators=n_estimators, max_depth=16, n_jobs=2, random_state=42
        )
    else:
        raise ValueError(f"Unknown model: {model_name}")
    model.fit(x_train, y_train)
    rmse = float(np.sqrt(mean_squared_error(y_test, model.predict(x_test))))
    task = Task.current_task()
    if task is not None:
        task.get_logger().report_scalar("validation", "RMSE", value=rmse, iteration=0)
    run_id = task.id if task is not None else "local"
    key = f"taxi/candidates/{run_id}/{model_name}.pkl"
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "model.pkl"
        joblib.dump(model, path)
        client.upload_file(str(path), bucket, key)
    print(f"{model_name}: RMSE={rmse:.4f}; s3://{bucket}/{key}")
    return rmse, key


def evaluate(
    hgb_small_rmse: float,
    hgb_small_key: str,
    hgb_large_rmse: float,
    hgb_large_key: str,
    rf_rmse: float,
    rf_key: str,
) -> tuple[str, str, float]:
    """Select the candidate with the lowest held-out RMSE."""
    results = [
        ("hgb_small", float(hgb_small_rmse), hgb_small_key),
        ("hgb_large", float(hgb_large_rmse), hgb_large_key),
        ("random_forest", float(rf_rmse), rf_key),
    ]
    name, rmse, key = min(results, key=lambda result: result[1])
    print(f"Best candidate: {name}, RMSE={rmse:.4f}, key={key}")
    return name, key, rmse


def save_model(
    best_name: str, best_key: str, best_rmse: float, bucket: str, endpoint: str
) -> str:
    """Publish the chosen model and a machine-readable selection manifest."""
    import json

    import boto3

    client = boto3.client("s3", endpoint_url=endpoint)
    final_key = "taxi/models/best_model.pkl"
    client.copy_object(
        Bucket=bucket, Key=final_key, CopySource={"Bucket": bucket, "Key": best_key}
    )
    manifest = {
        "model": best_name,
        "rmse": float(best_rmse),
        "source_key": best_key,
        "model_uri": f"s3://{bucket}/{final_key}",
    }
    client.put_object(
        Bucket=bucket,
        Key="taxi/models/best_model.json",
        Body=json.dumps(manifest, indent=2).encode(),
        ContentType="application/json",
    )
    client.head_object(Bucket=bucket, Key=final_key)
    print(json.dumps(manifest, indent=2))
    return manifest["model_uri"]


def build_pipeline() -> PipelineController:
    if not BUCKET:
        raise ValueError("Set S3_BUCKET_NAME before starting the pipeline")
    pipeline = PipelineController(
        name="Taxi fare model selection",
        project="module-7-final-kim",
        version="1.0.0",
    )
    pipeline.set_default_execution_queue("default")
    pipeline.add_parameter("bucket", "S3 bucket for processed data and models", BUCKET)
    pipeline.add_parameter("endpoint", "S3 API endpoint", ENDPOINT)
    pipeline.add_parameter("processed_key", "Airflow output key", PROCESSED_KEY)
    common = {"docker": "python:3.12-slim", "packages": PACKAGES,
              "repo": REPOSITORY, "repo_branch": "main"}

    pipeline.add_function_step(
        name="load_data",
        function=load_data,
        function_kwargs={"bucket": "${pipeline.bucket}",
                         "processed_key": "${pipeline.processed_key}",
                         "endpoint": "${pipeline.endpoint}"},
        function_return=["dataset_uri"],
        **common,
    )
    candidates = (
        ("hgb_small", "hist_gradient_boosting", 80, 0.05),
        ("hgb_large", "hist_gradient_boosting", 160, 0.1),
        ("rf", "random_forest", 100, 0.0),
    )
    for step, model, count, rate in candidates:
        pipeline.add_function_step(
            name=f"train_{step}",
            function=train_models,
            function_kwargs={"dataset_uri": "${load_data.dataset_uri}",
                             "model_name": model, "n_estimators": count,
                             "learning_rate": rate,
                             "bucket": "${pipeline.bucket}",
                             "endpoint": "${pipeline.endpoint}"},
            function_return=["rmse", "candidate_key"],
            **common,
        )
    pipeline.add_function_step(
        name="evaluate",
        function=evaluate,
        function_kwargs={"hgb_small_rmse": "${train_hgb_small.rmse}",
                         "hgb_small_key": "${train_hgb_small.candidate_key}",
                         "hgb_large_rmse": "${train_hgb_large.rmse}",
                         "hgb_large_key": "${train_hgb_large.candidate_key}",
                         "rf_rmse": "${train_rf.rmse}",
                         "rf_key": "${train_rf.candidate_key}"},
        function_return=["best_name", "best_key", "best_rmse"],
        **common,
    )
    pipeline.add_function_step(
        name="save_model",
        function=save_model,
        function_kwargs={"best_name": "${evaluate.best_name}",
                         "best_key": "${evaluate.best_key}",
                         "best_rmse": "${evaluate.best_rmse}",
                         "bucket": "${pipeline.bucket}",
                         "endpoint": "${pipeline.endpoint}"},
        function_return=["model_uri"],
        **common,
    )
    return pipeline


if __name__ == "__main__":
    build_pipeline().start_locally(run_pipeline_steps_locally=False)
