from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from flows.quality import REQUIRED_COLUMNS


def make_trips(
    n: int = 120,
    days: int = 2,
    seed: int = 7,
    start: str = "2024-01-01",
) -> pd.DataFrame:
    """Build a small valid TLC-shaped frame for tests."""
    rng = np.random.default_rng(seed)
    start_ts = pd.Timestamp(start)
    pickup = start_ts + pd.to_timedelta(rng.integers(0, days * 24 * 60, n), unit="m")
    duration = rng.integers(5, 46, n)
    dropoff = pickup + pd.to_timedelta(duration, unit="m")
    fare = np.round(rng.uniform(5.0, 35.0, n), 2)
    tip = np.round(fare * rng.uniform(0.0, 0.3, n), 2)
    distance = np.round(rng.uniform(0.5, 20.0, n), 2)
    total = np.round(fare + tip + 3.0, 2)
    frame = pd.DataFrame(
        {
            "VendorID": rng.choice([1, 2], n),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": dropoff,
            "passenger_count": rng.integers(1, 5, n).astype(float),
            "trip_distance": distance,
            "RatecodeID": rng.choice([1.0, 2.0], n),
            "store_and_fwd_flag": rng.choice(["N", "Y"], n, p=[0.95, 0.05]),
            "PULocationID": rng.integers(1, 266, n),
            "DOLocationID": rng.integers(1, 266, n),
            "payment_type": rng.choice([1, 2], n),
            "fare_amount": fare,
            "extra": 1.0,
            "mta_tax": 0.5,
            "tip_amount": tip,
            "tolls_amount": 0.0,
            "improvement_surcharge": 1.0,
            "total_amount": total,
            "congestion_surcharge": 2.5,
            "Airport_fee": 0.0,
        }
    )
    return frame[REQUIRED_COLUMNS]


@pytest.fixture
def good_trips() -> pd.DataFrame:
    return make_trips()
