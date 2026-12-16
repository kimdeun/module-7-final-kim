"""Validation and feature preparation for the taxi-fare dataset."""

import numpy as np
import pandas as pd
import pandera.pandas as pa
from pandera import Check


COORDINATES = (
    "pickup_latitude",
    "pickup_longitude",
    "dropoff_latitude",
    "dropoff_longitude",
)
NUMERIC_COLUMNS = ("fare_amount", *COORDINATES, "passenger_count")
FEATURE_COLUMNS = (
    *COORDINATES,
    "passenger_count",
    "pickup_hour",
    "pickup_weekday",
    "trip_distance_km",
)
TARGET_COLUMN = "fare_amount"


taxi_schema = pa.DataFrameSchema(
    {
        "fare_amount": pa.Column(float, Check.gt(0)),
        "pickup_latitude": pa.Column(float, Check.in_range(40, 42)),
        "pickup_longitude": pa.Column(float, Check.in_range(-75, -72)),
        "dropoff_latitude": pa.Column(float, Check.in_range(40, 42)),
        "dropoff_longitude": pa.Column(float, Check.in_range(-75, -72)),
        "passenger_count": pa.Column(int, Check.in_range(1, 8)),
        "pickup_hour": pa.Column(int, Check.in_range(0, 23)),
        "pickup_weekday": pa.Column(int, Check.in_range(0, 6)),
        "trip_distance_km": pa.Column(float, Check.in_range(0, 100)),
    },
    strict=True,
    coerce=True,
)


def transform_taxi_data(raw: pd.DataFrame) -> pd.DataFrame:
    """Remove invalid trips, derive time and distance features, then validate."""
    required = {"pickup_datetime", *NUMERIC_COLUMNS}
    missing = required.difference(raw.columns)
    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    data = raw.loc[:, ["pickup_datetime", *NUMERIC_COLUMNS]].copy()
    for column in NUMERIC_COLUMNS:
        data[column] = pd.to_numeric(data[column], errors="coerce")
    data["pickup_datetime"] = pd.to_datetime(
        data["pickup_datetime"], utc=True, errors="coerce"
    )
    data = data.replace([np.inf, -np.inf], np.nan).dropna()

    valid = (
        data["fare_amount"].between(0.01, 500)
        & data["pickup_latitude"].between(40, 42)
        & data["dropoff_latitude"].between(40, 42)
        & data["pickup_longitude"].between(-75, -72)
        & data["dropoff_longitude"].between(-75, -72)
        & data["passenger_count"].between(1, 8)
        & data["passenger_count"].mod(1).eq(0)
    )
    data = data.loc[valid].copy()
    if data.empty:
        raise ValueError("No valid trips remain after cleaning")

    data["passenger_count"] = data["passenger_count"].astype(int)
    data["pickup_hour"] = data["pickup_datetime"].dt.hour.astype(int)
    data["pickup_weekday"] = data["pickup_datetime"].dt.day_of_week.astype(int)

    lat1 = np.radians(data["pickup_latitude"])
    lat2 = np.radians(data["dropoff_latitude"])
    dlat = lat2 - lat1
    dlon = np.radians(data["dropoff_longitude"] - data["pickup_longitude"])
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    data["trip_distance_km"] = 6371.0 * 2 * np.arcsin(np.sqrt(a))
    data = data.loc[data["trip_distance_km"].between(0, 100)]

    result = data.loc[:, [*FEATURE_COLUMNS, TARGET_COLUMN]].reset_index(drop=True)
    return taxi_schema.validate(result, lazy=True)
