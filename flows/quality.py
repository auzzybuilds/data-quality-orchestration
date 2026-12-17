"""Data-quality checks for raw and processed NYC taxi trip data."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import pandas as pd

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]

KEY_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "fare_amount",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
]

SUMMARY_COLUMNS = [
    "pickup_date",
    "trips",
    "total_fare",
    "avg_fare",
    "avg_distance",
    "avg_duration_minutes",
    "avg_tip_rate",
    "total_tips",
    "total_amount",
]

LOCATION_MIN = 1
LOCATION_MAX = 265


@dataclass
class CheckResult:
    name: str
    passed: bool
    observed: str
    expectation: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class DataQualityError(RuntimeError):
    """Raised when one or more data-quality checks fail."""

    def __init__(self, stage: str, failures: list[CheckResult]):
        self.stage = stage
        self.failures = failures
        names = ", ".join(failure.name for failure in failures)
        super().__init__(f"{stage} data-quality checks failed: {names}")


def month_bounds(month: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Return [start, end) timestamps for a YYYY-MM month."""
    start = pd.Timestamp(f"{month}-01")
    end = start + pd.offsets.MonthBegin(1)
    return start, end


def days_in_month(month: str) -> int:
    """Return the number of calendar days in a YYYY-MM month."""
    start, end = month_bounds(month)
    return int((end - start).days)


def _has_columns(frame: pd.DataFrame, columns: list[str]) -> list[str]:
    return [column for column in columns if column not in frame.columns]


def _missing_result(name: str, missing: list[str]) -> CheckResult:
    return CheckResult(
        name=name,
        passed=False,
        observed=f"missing columns: {', '.join(missing)}",
        expectation="all required columns present",
    )


def run_raw_checks(
    frame: pd.DataFrame,
    month: str,
    min_rows: int = 2_500_000,
) -> list[CheckResult]:
    """Run quality gates on the raw monthly trip file."""
    results: list[CheckResult] = []
    start, end = month_bounds(month)

    missing = _has_columns(frame, REQUIRED_COLUMNS)
    results.append(
        CheckResult(
            name="required_columns",
            passed=not missing,
            observed=f"{len(frame.columns)} columns" if not missing else f"missing {missing}",
            expectation=f"all {len(REQUIRED_COLUMNS)} TLC columns present",
        )
    )

    row_count = len(frame)
    results.append(
        CheckResult(
            name="row_count",
            passed=row_count >= min_rows,
            observed=f"{row_count:,} rows",
            expectation=f">= {min_rows:,} rows",
        )
    )

    if _has_columns(frame, ["tpep_pickup_datetime"]):
        results.append(_missing_result("pickup_within_month", ["tpep_pickup_datetime"]))
    else:
        pickup = pd.to_datetime(frame["tpep_pickup_datetime"], errors="coerce")
        in_month = float(pickup.between(start, end, inclusive="left").mean())
        results.append(
            CheckResult(
                name="pickup_within_month",
                passed=in_month >= 0.999,
                observed=f"{in_month * 100:.4f}% inside {month}",
                expectation=">= 99.9% of pickups inside month",
            )
        )

    missing_keys = _has_columns(frame, KEY_COLUMNS)
    if missing_keys:
        results.append(_missing_result("key_null_rate", missing_keys))
    else:
        null_rates = {column: float(frame[column].isna().mean()) for column in KEY_COLUMNS}
        worst_column = max(null_rates, key=null_rates.get)
        worst_rate = null_rates[worst_column]
        results.append(
            CheckResult(
                name="key_null_rate",
                passed=worst_rate <= 0.001,
                observed=f"max {worst_rate * 100:.4f}% ({worst_column})",
                expectation="<= 0.1% nulls in key columns",
            )
        )

    if _has_columns(frame, ["fare_amount"]):
        results.append(_missing_result("fare_range", ["fare_amount"]))
    else:
        fare = pd.to_numeric(frame["fare_amount"], errors="coerce")
        share = float(fare.between(-100, 1000).mean())
        results.append(
            CheckResult(
                name="fare_range",
                passed=share >= 0.995,
                observed=f"{share * 100:.4f}% in [-100, 1000]",
                expectation=">= 99.5% of fares in [-100, 1000]",
            )
        )

    if _has_columns(frame, ["trip_distance"]):
        results.append(_missing_result("distance_range", ["trip_distance"]))
    else:
        distance = pd.to_numeric(frame["trip_distance"], errors="coerce")
        share = float(distance.between(0, 500).mean())
        results.append(
            CheckResult(
                name="distance_range",
                passed=share >= 0.999,
                observed=f"{share * 100:.4f}% in [0, 500]",
                expectation=">= 99.9% of distances in [0, 500] miles",
            )
        )

    if _has_columns(frame, ["tpep_pickup_datetime", "tpep_dropoff_datetime"]):
        results.append(
            _missing_result("dropoff_after_pickup", ["tpep_pickup_datetime", "tpep_dropoff_datetime"])
        )
    else:
        pickup = pd.to_datetime(frame["tpep_pickup_datetime"], errors="coerce")
        dropoff = pd.to_datetime(frame["tpep_dropoff_datetime"], errors="coerce")
        share = float((dropoff >= pickup).mean())
        results.append(
            CheckResult(
                name="dropoff_after_pickup",
                passed=share >= 0.999,
                observed=f"{share * 100:.4f}% with dropoff >= pickup",
                expectation=">= 99.9% with dropoff >= pickup",
            )
        )

    missing_locations = _has_columns(frame, ["PULocationID", "DOLocationID"])
    if missing_locations:
        results.append(_missing_result("location_ids", missing_locations))
    else:
        valid = True
        observed_parts = []
        for column in ("PULocationID", "DOLocationID"):
            values = pd.to_numeric(frame[column], errors="coerce")
            nulls = int(values.isna().sum())
            outside = int((~values.dropna().between(LOCATION_MIN, LOCATION_MAX)).sum())
            valid = valid and nulls == 0 and outside == 0
            observed_parts.append(f"{column}: {nulls} null, {outside} outside range")
        results.append(
            CheckResult(
                name="location_ids",
                passed=valid,
                observed="; ".join(observed_parts),
                expectation=f"all IDs in [{LOCATION_MIN}, {LOCATION_MAX}] with no nulls",
            )
        )

    if _has_columns(frame, ["passenger_count"]):
        results.append(_missing_result("passenger_count", ["passenger_count"]))
    else:
        passengers = pd.to_numeric(frame["passenger_count"], errors="coerce")
        null_rate = float(passengers.isna().mean())
        outside = int((~passengers.dropna().between(0, 9)).sum())
        results.append(
            CheckResult(
                name="passenger_count",
                passed=null_rate <= 0.10 and outside == 0,
                observed=f"{null_rate * 100:.4f}% null, {outside} outside [0, 9]",
                expectation="<= 10% nulls and all non-null values in [0, 9]",
            )
        )

    if _has_columns(frame, ["fare_amount"]):
        results.append(_missing_result("avg_fare", ["fare_amount"]))
    else:
        avg_fare = float(pd.to_numeric(frame["fare_amount"], errors="coerce").mean())
        results.append(
            CheckResult(
                name="avg_fare",
                passed=10.0 <= avg_fare <= 40.0,
                observed=f"mean fare ${avg_fare:.2f}",
                expectation="mean fare between $10 and $40",
            )
        )

    return results


def run_processed_checks(
    summary: pd.DataFrame,
    month: str,
    expected_days: int | None = None,
    min_clean_rows: int = 2_500_000,
) -> list[CheckResult]:
    """Run quality gates on the daily summary produced by the transform."""
    if expected_days is None:
        expected_days = days_in_month(month)
    results: list[CheckResult] = []
    start, end = month_bounds(month)

    missing = _has_columns(summary, SUMMARY_COLUMNS)
    results.append(
        CheckResult(
            name="summary_columns",
            passed=not missing,
            observed=f"{len(summary.columns)} columns" if not missing else f"missing {missing}",
            expectation=f"all {len(SUMMARY_COLUMNS)} summary columns present",
        )
    )
    if missing:
        return results

    results.append(
        CheckResult(
            name="summary_row_count",
            passed=len(summary) == expected_days,
            observed=f"{len(summary)} rows",
            expectation=f"exactly {expected_days} daily rows",
        )
    )

    null_cells = int(summary.isna().sum().sum())
    results.append(
        CheckResult(
            name="no_nulls_summary",
            passed=null_cells == 0,
            observed=f"{null_cells} null cells",
            expectation="0 null cells",
        )
    )

    total_trips = int(summary["trips"].sum())
    results.append(
        CheckResult(
            name="trips_total",
            passed=total_trips >= min_clean_rows,
            observed=f"{total_trips:,} clean trips",
            expectation=f">= {min_clean_rows:,} clean trips",
        )
    )

    if total_trips > 0:
        weighted_fare = float((summary["avg_fare"] * summary["trips"]).sum() / total_trips)
    else:
        weighted_fare = 0.0
    results.append(
        CheckResult(
            name="avg_fare_plausible",
            passed=10.0 <= weighted_fare <= 40.0,
            observed=f"weighted mean fare ${weighted_fare:.2f}",
            expectation="weighted mean fare between $10 and $40",
        )
    )

    dates = pd.to_datetime(summary["pickup_date"], errors="coerce")
    in_month = dates.between(start, end, inclusive="left")
    unique_days = int(dates.dt.date.nunique())
    results.append(
        CheckResult(
            name="dates_in_month",
            passed=bool(in_month.all()) and unique_days == expected_days,
            observed=f"{unique_days} unique days, {int((~in_month).sum())} outside {month}",
            expectation=f"{expected_days} unique days inside {month}",
        )
    )
    return results


def assert_checks(results: list[CheckResult], stage: str) -> None:
    failures = [result for result in results if not result.passed]
    if failures:
        raise DataQualityError(stage, failures)
