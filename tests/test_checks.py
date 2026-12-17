from __future__ import annotations

import pandas as pd
import pytest

from flows.quality import (
    DataQualityError,
    assert_checks,
    run_processed_checks,
    run_raw_checks,
)
from flows.transform import transform_trips
from tests.conftest import make_trips


def test_raw_checks_pass_on_valid_frame(good_trips) -> None:
    results = run_raw_checks(good_trips, "2024-01", min_rows=100)
    assert all(result.passed for result in results), [r for r in results if not r.passed]
    names = {result.name for result in results}
    assert {
        "required_columns",
        "row_count",
        "pickup_within_month",
        "key_null_rate",
        "fare_range",
        "distance_range",
        "dropoff_after_pickup",
        "location_ids",
        "passenger_count",
        "avg_fare",
    } <= names


def test_raw_checks_fail_on_bad_data(good_trips) -> None:
    bad = good_trips.copy()
    bad.loc[0, "fare_amount"] = -500.0
    bad.loc[1, "fare_amount"] = 5000.0
    bad.loc[2, "trip_distance"] = 1000.0
    bad.loc[3, "tpep_pickup_datetime"] = pd.NaT
    bad.loc[4, "tpep_dropoff_datetime"] = bad.loc[4, "tpep_pickup_datetime"] - pd.Timedelta(hours=2)
    bad.loc[5, "PULocationID"] = 999
    bad.loc[6, "passenger_count"] = 42
    bad.loc[7, "tpep_pickup_datetime"] = pd.Timestamp("2023-12-15")
    bad["fare_amount"] = bad["fare_amount"].astype(float)
    bad.loc[8:, "fare_amount"] = 500.0

    results = run_raw_checks(bad, "2024-01", min_rows=100)
    failed = {result.name for result in results if not result.passed}
    assert "row_count" not in failed  # still 120 rows
    assert {"key_null_rate", "fare_range", "distance_range", "dropoff_after_pickup", "location_ids", "passenger_count", "avg_fare"} <= failed


def test_raw_checks_fail_on_too_few_rows(good_trips) -> None:
    results = run_raw_checks(good_trips, "2024-01", min_rows=10_000)
    failed = {result.name for result in results if not result.passed}
    assert failed == {"row_count"}


def test_raw_checks_fail_on_missing_columns(good_trips) -> None:
    results = run_raw_checks(good_trips.drop(columns=["fare_amount"]), "2024-01", min_rows=100)
    failed = {result.name for result in results if not result.passed}
    assert "required_columns" in failed
    assert "fare_range" in failed
    assert "avg_fare" in failed


def test_processed_checks_pass_on_transformed_summary(good_trips) -> None:
    summary, stats = transform_trips(good_trips, "2024-01")
    assert stats["days"] == 2
    results = run_processed_checks(summary, "2024-01", expected_days=2, min_clean_rows=100)
    assert all(result.passed for result in results), [r for r in results if not r.passed]


def test_processed_checks_default_expected_days_uses_calendar_month() -> None:
    frame = make_trips(n=300, days=29, start="2024-02-01")
    summary, stats = transform_trips(frame, "2024-02")
    assert stats["days"] == 29
    results = run_processed_checks(summary, "2024-02", min_clean_rows=100)
    assert all(result.passed for result in results), [r for r in results if not r.passed]
    row_check = next(result for result in results if result.name == "summary_row_count")
    assert row_check.observed == "29 rows"
    assert row_check.expectation == "exactly 29 daily rows"


def test_processed_checks_fail_on_bad_summary(good_trips) -> None:
    summary, _ = transform_trips(good_trips, "2024-01")
    bad = summary.copy()
    bad.loc[0, "avg_fare"] = 500.0
    bad.loc[1, "trips"] = 0
    results = run_processed_checks(bad, "2024-01", expected_days=31, min_clean_rows=10_000)
    failed = {result.name for result in results if not result.passed}
    assert {"summary_row_count", "trips_total", "avg_fare_plausible", "dates_in_month"} <= failed


def test_assert_checks_raises_with_failed_names(good_trips) -> None:
    results = run_raw_checks(good_trips, "2024-01", min_rows=10_000)
    with pytest.raises(DataQualityError) as excinfo:
        assert_checks(results, "raw")
    assert excinfo.value.stage == "raw"
    assert [failure.name for failure in excinfo.value.failures] == ["row_count"]
