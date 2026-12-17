from __future__ import annotations

import pandas as pd
import pytest

from flows.transform import SUMMARY_COLUMNS, transform_trips
from tests.conftest import make_trips


def test_transform_filters_invalid_rows_and_aggregates(good_trips) -> None:
    frame = good_trips.copy()
    frame.loc[0, "fare_amount"] = -25.0
    frame.loc[1, "trip_distance"] = 900.0
    frame.loc[2, "tpep_dropoff_datetime"] = frame.loc[2, "tpep_pickup_datetime"] - pd.Timedelta(minutes=5)
    frame.loc[3, "tpep_pickup_datetime"] = pd.Timestamp("2024-02-02 10:00:00")
    frame.loc[3, "tpep_dropoff_datetime"] = pd.Timestamp("2024-02-02 10:20:00")

    summary, stats = transform_trips(frame, "2024-01")

    assert list(summary.columns) == SUMMARY_COLUMNS
    assert stats["raw_rows"] == len(frame)
    assert stats["clean_rows"] == len(frame) - 4
    assert stats["dropped_rows"] == 4
    assert stats["days"] == 2
    assert summary["trips"].sum() == len(frame) - 4
    assert summary["pickup_date"].tolist() == ["2024-01-01", "2024-01-02"]
    expected_fare = round(float(frame.drop(index=[0, 1, 2, 3])["fare_amount"].sum()), 2)
    assert summary["total_fare"].sum() == pytest.approx(expected_fare, abs=0.01)
    assert 0 <= stats["avg_tip_rate"] <= 1
    assert stats["top_pickup_hour"] in range(24)


def test_transform_handles_zero_fare_rows_without_infinite_tip_rate() -> None:
    frame = make_trips(n=20, days=1)
    frame.loc[0, "fare_amount"] = 0.0
    frame.loc[0, "tip_amount"] = 0.0
    summary, stats = transform_trips(frame, "2024-01")
    assert len(summary) == 1
    assert stats["clean_rows"] == 20
    assert summary["avg_tip_rate"].notna().all()
    assert summary["avg_tip_rate"].iloc[0] <= 1
