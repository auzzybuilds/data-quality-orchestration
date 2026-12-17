from __future__ import annotations

import json

import pandas as pd
import pytest
from prefect import flow, task

from flows.quality import DataQualityError
from flows.taxi_etl import taxi_etl_flow
from tests.conftest import make_trips


def test_flow_succeeds_on_good_parquet(tmp_path) -> None:
    source = tmp_path / "good.parquet"
    make_trips(n=150, days=2).to_parquet(source, index=False)

    report = taxi_etl_flow(
        month="2024-01",
        source_path=str(source),
        raw_dir=str(tmp_path / "raw"),
        processed_dir=str(tmp_path / "processed"),
        reports_dir=str(tmp_path / "reports"),
        min_rows=100,
        expected_days=2,
    )

    assert report["stats"]["raw_rows"] == 150
    assert report["stats"]["clean_rows"] == 150
    assert report["stats"]["days"] == 2
    assert all(check["passed"] for check in report["raw_checks"])
    assert all(check["passed"] for check in report["processed_checks"])

    summary_path = tmp_path / "processed" / "daily_summary_2024-01.parquet"
    report_path = tmp_path / "reports" / "run_report.json"
    assert summary_path.exists()
    assert report_path.exists()
    saved = json.loads(report_path.read_text())
    assert saved["stats"]["clean_rows"] == 150
    assert len(pd.read_parquet(summary_path)) == 2
    assert not (tmp_path / "reports" / "alerts.log").exists()


def test_flow_fails_on_bad_data_and_logs_alert(tmp_path) -> None:
    bad = make_trips(n=150, days=2)
    bad.loc[0, "fare_amount"] = -500.0
    bad.loc[1, "fare_amount"] = 5000.0
    bad.loc[2, "trip_distance"] = 1000.0
    bad.loc[3, "tpep_pickup_datetime"] = pd.NaT
    bad.loc[4, "PULocationID"] = 999
    bad["fare_amount"] = bad["fare_amount"].astype(float)
    bad.loc[5:, "fare_amount"] = 500.0
    source = tmp_path / "bad.parquet"
    bad.to_parquet(source, index=False)

    with pytest.raises(DataQualityError) as excinfo:
        taxi_etl_flow(
            month="2024-01",
            source_path=str(source),
            raw_dir=str(tmp_path / "raw"),
            processed_dir=str(tmp_path / "processed"),
            reports_dir=str(tmp_path / "reports"),
            min_rows=100,
            expected_days=2,
        )

    assert excinfo.value.stage == "raw"
    failed_names = {failure.name for failure in excinfo.value.failures}
    assert {"key_null_rate", "fare_range", "distance_range", "location_ids", "avg_fare"} <= failed_names

    alert_path = tmp_path / "reports" / "alerts.log"
    assert alert_path.exists()
    lines = [json.loads(line) for line in alert_path.read_text().splitlines() if line.strip()]
    assert len(lines) == 1
    assert lines[0]["severity"] == "ERROR"
    assert lines[0]["stage"] == "raw"
    assert "fare_range" in {check["name"] for check in lines[0]["failed_checks"]}
    assert not (tmp_path / "processed" / "daily_summary_2024-01.parquet").exists()


def test_flow_fails_on_processed_checks_and_logs_alert(tmp_path) -> None:
    source = tmp_path / "good.parquet"
    make_trips(n=150, days=2).to_parquet(source, index=False)

    with pytest.raises(DataQualityError) as excinfo:
        taxi_etl_flow(
            month="2024-01",
            source_path=str(source),
            raw_dir=str(tmp_path / "raw"),
            processed_dir=str(tmp_path / "processed"),
            reports_dir=str(tmp_path / "reports"),
            min_rows=100,
            expected_days=31,
        )

    assert excinfo.value.stage == "processed"
    failed_names = {failure.name for failure in excinfo.value.failures}
    assert {"summary_row_count", "dates_in_month"} <= failed_names
    alert_path = tmp_path / "reports" / "alerts.log"
    assert alert_path.exists()
    record = json.loads(alert_path.read_text().splitlines()[0])
    assert record["stage"] == "processed"


def test_task_retries_after_transient_failure() -> None:
    attempts = {"count": 0}

    @task(retries=2, retry_delay_seconds=0)
    def flaky_task() -> str:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise ConnectionError("transient failure")
        return "recovered"

    @flow
    def retry_flow() -> str:
        return flaky_task()

    assert retry_flow() == "recovered"
    assert attempts["count"] == 2
