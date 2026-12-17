"""Transform raw NYC taxi trips into a daily summary."""

from __future__ import annotations

from typing import Any

import pandas as pd

from flows.quality import month_bounds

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


def transform_trips(frame: pd.DataFrame, month: str) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Filter invalid trips and aggregate them by pickup date.

    Rows are kept only when the pickup is inside the requested month, the
    dropoff is not before the pickup, the fare is in [0, 1000], and the
    distance is in [0, 500] miles. The function returns the daily summary and
    a dictionary of run statistics.
    """
    start, end = month_bounds(month)
    raw_rows = len(frame)

    pickup = pd.to_datetime(frame["tpep_pickup_datetime"], errors="coerce")
    dropoff = pd.to_datetime(frame["tpep_dropoff_datetime"], errors="coerce")
    fare = pd.to_numeric(frame["fare_amount"], errors="coerce")
    distance = pd.to_numeric(frame["trip_distance"], errors="coerce")

    mask = (
        pickup.between(start, end, inclusive="left")
        & (dropoff >= pickup)
        & fare.between(0, 1000)
        & distance.between(0, 500)
    )
    clean = frame.loc[mask].copy()
    clean["tpep_pickup_datetime"] = pickup.loc[mask]
    clean["tpep_dropoff_datetime"] = dropoff.loc[mask]
    clean["fare_amount"] = fare.loc[mask]
    clean["trip_distance"] = distance.loc[mask]
    clean["tip_amount"] = pd.to_numeric(clean["tip_amount"], errors="coerce").fillna(0.0)
    clean["total_amount"] = pd.to_numeric(clean["total_amount"], errors="coerce").fillna(0.0)
    clean["passenger_count"] = pd.to_numeric(clean["passenger_count"], errors="coerce")

    clean["pickup_date"] = clean["tpep_pickup_datetime"].dt.strftime("%Y-%m-%d")
    clean["duration_minutes"] = (
        clean["tpep_dropoff_datetime"] - clean["tpep_pickup_datetime"]
    ).dt.total_seconds() / 60.0
    clean["tip_rate"] = clean["tip_amount"] / clean["fare_amount"].where(clean["fare_amount"] > 0)

    summary = (
        clean.groupby("pickup_date", as_index=False)
        .agg(
            trips=("fare_amount", "size"),
            total_fare=("fare_amount", "sum"),
            avg_fare=("fare_amount", "mean"),
            avg_distance=("trip_distance", "mean"),
            avg_duration_minutes=("duration_minutes", "mean"),
            avg_tip_rate=("tip_rate", "mean"),
            total_tips=("tip_amount", "sum"),
            total_amount=("total_amount", "sum"),
        )
        .sort_values("pickup_date")
        .reset_index(drop=True)
    )
    summary = summary[SUMMARY_COLUMNS]
    summary["trips"] = summary["trips"].astype("int64")
    for column, digits in (
        ("total_fare", 2),
        ("avg_fare", 2),
        ("avg_distance", 3),
        ("avg_duration_minutes", 2),
        ("avg_tip_rate", 4),
        ("total_tips", 2),
        ("total_amount", 2),
    ):
        summary[column] = summary[column].round(digits)

    hour_counts = clean["tpep_pickup_datetime"].dt.hour.value_counts()
    top_hour = int(hour_counts.index[0]) if len(hour_counts) else None
    top_hour_trips = int(hour_counts.iloc[0]) if len(hour_counts) else 0

    clean_rows = len(clean)
    dropped_rows = raw_rows - clean_rows
    stats: dict[str, Any] = {
        "month": month,
        "raw_rows": int(raw_rows),
        "clean_rows": int(clean_rows),
        "dropped_rows": int(dropped_rows),
        "dropped_pct": round(dropped_rows / raw_rows * 100, 3) if raw_rows else 0.0,
        "kept_pct": round(clean_rows / raw_rows * 100, 3) if raw_rows else 0.0,
        "days": int(summary["pickup_date"].nunique()),
        "total_fare": round(float(clean["fare_amount"].sum()), 2),
        "total_tips": round(float(clean["tip_amount"].sum()), 2),
        "total_amount": round(float(clean["total_amount"].sum()), 2),
        "avg_fare": round(float(clean["fare_amount"].mean()), 4) if clean_rows else 0.0,
        "avg_distance": round(float(clean["trip_distance"].mean()), 4) if clean_rows else 0.0,
        "avg_duration_minutes": round(float(clean["duration_minutes"].mean()), 4) if clean_rows else 0.0,
        "avg_tip_rate": round(float(clean["tip_rate"].mean()), 4) if clean_rows else 0.0,
        "avg_passengers": round(float(clean["passenger_count"].mean()), 4) if clean_rows else 0.0,
        "top_pickup_hour": top_hour,
        "top_pickup_hour_trips": top_hour_trips,
    }
    return summary, stats
