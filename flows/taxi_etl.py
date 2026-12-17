"""Prefect flow: NYC TLC yellow taxi monthly ETL with data-quality gates.

Run locally against a Prefect server:

    PREFECT_API_URL=http://127.0.0.1:4200/api python -m flows.taxi_etl --month 2024-01

Run against a local parquet file (for example a bad-data drill):

    python -m flows.taxi_etl --month 2024-01 --source path/to/file.parquet
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from prefect import flow, get_run_logger, task

from flows.quality import (
    CheckResult,
    DataQualityError,
    assert_checks,
    run_processed_checks,
    run_raw_checks,
)
from flows.transform import transform_trips

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RAW_DIR = ROOT / "data" / "raw"
DEFAULT_PROCESSED_DIR = ROOT / "data" / "processed"
DEFAULT_REPORTS_DIR = ROOT / "reports"
DATA_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
)
MIN_DOWNLOAD_BYTES = 1_000_000


def _find_quality_error(exc: BaseException) -> DataQualityError | None:
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        if isinstance(current, DataQualityError):
            return current
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return None


@task(retries=2, retry_delay_seconds=5, retry_jitter_factor=0.5)
def extract_trips(
    month: str,
    raw_dir: str | Path = DEFAULT_RAW_DIR,
    source_path: str | Path | None = None,
) -> pd.DataFrame:
    """Download the monthly TLC parquet file (or read a local source) and load it."""
    logger = get_run_logger()
    if source_path:
        path = Path(source_path)
        if not path.exists():
            raise FileNotFoundError(f"source parquet not found: {path}")
        logger.info("Reading local source parquet: %s", path)
    else:
        raw_path = Path(raw_dir)
        raw_path.mkdir(parents=True, exist_ok=True)
        path = raw_path / f"yellow_tripdata_{month}.parquet"
        if path.exists() and path.stat().st_size >= MIN_DOWNLOAD_BYTES:
            logger.info("Using cached parquet: %s (%d bytes)", path, path.stat().st_size)
        else:
            url = DATA_URL_TEMPLATE.format(month=month)
            temporary = path.with_suffix(".parquet.part")
            logger.info("Downloading %s", url)
            with requests.get(url, stream=True, timeout=120) as response:
                response.raise_for_status()
                with temporary.open("wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            handle.write(chunk)
            if temporary.stat().st_size < MIN_DOWNLOAD_BYTES:
                raise ValueError(
                    f"downloaded file is too small: {temporary.stat().st_size} bytes"
                )
            temporary.replace(path)
            logger.info("Downloaded %s (%d bytes)", path, path.stat().st_size)

    frame = pd.read_parquet(path)
    logger.info(
        "Extracted %d rows and %d columns from %s",
        len(frame),
        len(frame.columns),
        path.name,
    )
    return frame


@task
def validate_raw(
    frame: pd.DataFrame,
    month: str,
    min_rows: int = 2_500_000,
) -> list[CheckResult]:
    """Run raw-data quality gates and fail the task if any check fails."""
    logger = get_run_logger()
    results = run_raw_checks(frame, month, min_rows=min_rows)
    for result in results:
        logger.info(
            "RAW CHECK %s: %s | observed=%s | expected=%s",
            "PASS" if result.passed else "FAIL",
            result.name,
            result.observed,
            result.expectation,
        )
    assert_checks(results, "raw")
    return results


@task
def transform_and_validate(
    frame: pd.DataFrame,
    month: str,
    expected_days: int | None = None,
    min_clean_rows: int = 2_500_000,
) -> tuple[pd.DataFrame, dict[str, Any], list[CheckResult]]:
    """Filter and aggregate trips, then run quality gates on the summary."""
    logger = get_run_logger()
    summary, stats = transform_trips(frame, month)
    logger.info(
        "Transformed %d raw rows into %d clean rows across %d days (dropped %d, %.3f%%)",
        stats["raw_rows"],
        stats["clean_rows"],
        stats["days"],
        stats["dropped_rows"],
        stats["dropped_pct"],
    )
    logger.info(
        "Totals: fare=$%.2f tips=$%.2f amount=$%.2f | avg fare=$%.2f avg distance=%.3f mi avg duration=%.2f min avg tip rate=%.4f",
        stats["total_fare"],
        stats["total_tips"],
        stats["total_amount"],
        stats["avg_fare"],
        stats["avg_distance"],
        stats["avg_duration_minutes"],
        stats["avg_tip_rate"],
    )
    results = run_processed_checks(
        summary,
        month,
        expected_days=expected_days,
        min_clean_rows=min_clean_rows,
    )
    for result in results:
        logger.info(
            "PROCESSED CHECK %s: %s | observed=%s | expected=%s",
            "PASS" if result.passed else "FAIL",
            result.name,
            result.observed,
            result.expectation,
        )
    assert_checks(results, "processed")
    return summary, stats, results


@task
def publish_outputs(
    summary: pd.DataFrame,
    stats: dict[str, Any],
    raw_checks: list[CheckResult],
    processed_checks: list[CheckResult],
    month: str,
    processed_dir: str | Path = DEFAULT_PROCESSED_DIR,
    reports_dir: str | Path = DEFAULT_REPORTS_DIR,
) -> dict[str, Any]:
    """Write the daily summary parquet and the JSON run report."""
    logger = get_run_logger()
    processed_path = Path(processed_dir)
    reports_path = Path(reports_dir)
    processed_path.mkdir(parents=True, exist_ok=True)
    reports_path.mkdir(parents=True, exist_ok=True)

    summary_path = processed_path / f"daily_summary_{month}.parquet"
    summary.to_parquet(summary_path, index=False)

    report: dict[str, Any] = {
        "month": month,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "NYC TLC yellow taxi trip records",
        "stats": stats,
        "raw_checks": [result.to_dict() for result in raw_checks],
        "processed_checks": [result.to_dict() for result in processed_checks],
        "outputs": {
            "daily_summary": summary_path.name,
            "report": "run_report.json",
        },
    }
    report_path = reports_path / "run_report.json"
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    logger.info("Wrote daily summary: %s (%d rows)", summary_path, len(summary))
    logger.info("Wrote run report: %s", report_path)
    return report


@task
def send_alert(
    stage: str,
    error: str,
    failed_checks: list[CheckResult],
    reports_dir: str | Path = DEFAULT_REPORTS_DIR,
) -> dict[str, Any]:
    """Record a structured alert for a failed run and log it."""
    logger = get_run_logger()
    reports_path = Path(reports_dir)
    reports_path.mkdir(parents=True, exist_ok=True)
    record: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "severity": "ERROR",
        "stage": stage,
        "error": error,
        "failed_checks": [result.to_dict() for result in failed_checks],
    }
    alert_path = reports_path / "alerts.log"
    with alert_path.open("a") as handle:
        handle.write(json.dumps(record) + "\n")
    logger.error(
        "ALERT stage=%s error=%s failed_checks=%s alert_log=%s",
        stage,
        error,
        [result.name for result in failed_checks],
        alert_path,
    )
    return record


@flow(name="nyc-taxi-monthly-etl", log_prints=True)
def taxi_etl_flow(
    month: str = "2024-01",
    source_path: str | None = None,
    raw_dir: str = str(DEFAULT_RAW_DIR),
    processed_dir: str = str(DEFAULT_PROCESSED_DIR),
    reports_dir: str = str(DEFAULT_REPORTS_DIR),
    min_rows: int = 2_500_000,
    expected_days: int | None = None,
) -> dict[str, Any]:
    """Extract, validate, transform, validate again, and publish taxi metrics."""
    logger = get_run_logger()
    started = time.perf_counter()
    logger.info(
        "Starting NYC taxi ETL for %s (min_rows=%d, expected_days=%s)",
        month,
        min_rows,
        expected_days if expected_days is not None else "auto",
    )
    try:
        trips = extract_trips(month, raw_dir=raw_dir, source_path=source_path)
        raw_checks = validate_raw(trips, month, min_rows=min_rows)
        summary, stats, processed_checks = transform_and_validate(
            trips,
            month,
            expected_days=expected_days,
            min_clean_rows=min_rows,
        )
        report = publish_outputs(
            summary,
            stats,
            raw_checks,
            processed_checks,
            month,
            processed_dir=processed_dir,
            reports_dir=reports_dir,
        )
        elapsed = time.perf_counter() - started
        logger.info(
            "ETL completed for %s in %.2fs: %d raw rows, %d clean rows, %d days, total fare $%.2f",
            month,
            elapsed,
            stats["raw_rows"],
            stats["clean_rows"],
            stats["days"],
            stats["total_fare"],
        )
        return report
    except Exception as exc:
        quality_error = _find_quality_error(exc)
        stage = quality_error.stage if quality_error else "pipeline"
        failed_checks = quality_error.failures if quality_error else []
        send_alert(stage, str(exc), failed_checks, reports_dir=reports_dir)
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", default="2024-01", help="Month in YYYY-MM format")
    parser.add_argument("--source", default=None, help="Local parquet file to use instead of downloading")
    parser.add_argument("--raw-dir", default=str(DEFAULT_RAW_DIR))
    parser.add_argument("--processed-dir", default=str(DEFAULT_PROCESSED_DIR))
    parser.add_argument("--reports-dir", default=str(DEFAULT_REPORTS_DIR))
    parser.add_argument("--min-rows", type=int, default=2_500_000)
    parser.add_argument(
        "--expected-days",
        type=int,
        default=None,
        help="Expected daily rows; defaults to the number of calendar days in the month",
    )
    args = parser.parse_args(argv)
    try:
        taxi_etl_flow(
            month=args.month,
            source_path=args.source,
            raw_dir=args.raw_dir,
            processed_dir=args.processed_dir,
            reports_dir=args.reports_dir,
            min_rows=args.min_rows,
            expected_days=args.expected_days,
        )
    except Exception as exc:
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
