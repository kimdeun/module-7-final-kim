import pandas as pd
import pytest

from src.data_pipeline import transform_taxi_data


def test_transform_keeps_valid_trip_and_builds_features():
    raw = pd.DataFrame(
        [
            {
                "pickup_datetime": "2015-05-07 19:52:06 UTC",
                "pickup_latitude": 40.73835,
                "pickup_longitude": -73.99982,
                "dropoff_latitude": 40.72322,
                "dropoff_longitude": -73.99951,
                "passenger_count": 1,
                "fare_amount": 7.5,
            }
        ]
    )

    result = transform_taxi_data(raw)

    assert len(result) == 1
    assert result.loc[0, "pickup_hour"] == 19
    assert result.loc[0, "pickup_weekday"] == 3
    assert 1.6 < result.loc[0, "trip_distance_km"] < 1.8


def test_transform_drops_invalid_coordinates_and_fares():
    raw = pd.DataFrame(
        {
            "pickup_datetime": ["2015-05-07 19:52:06 UTC"] * 3,
            "pickup_latitude": [40.7, 0, 40.7],
            "pickup_longitude": [-73.9] * 3,
            "dropoff_latitude": [40.8] * 3,
            "dropoff_longitude": [-73.8] * 3,
            "passenger_count": [1] * 3,
            "fare_amount": [10, 10, -5],
        }
    )

    assert len(transform_taxi_data(raw)) == 1


def test_transform_rejects_missing_columns():
    with pytest.raises(ValueError, match="Missing columns"):
        transform_taxi_data(pd.DataFrame({"fare_amount": [10]}))
