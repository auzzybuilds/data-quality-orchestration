# Data Quality Orchestration — NYC Taxi ETL with Prefect

[![CI](https://github.com/auzzybuilds/data-quality-orchestration/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/auzzybuilds/data-quality-orchestration/actions/workflows/ci.yml)

A Prefect 3 pipeline that downloads real NYC TLC yellow taxi trip data, validates it with data-quality gates, builds a daily summary, validates the output again, and fails the run with a logged alert when the data is bad.

![Prefect flow run with real task logs](docs/prefect-run.png)

## Measured run (2026-12-17)

Run against a local Prefect 3.9.8 server with Python 3.12.3, pandas 3.1.2 and PyArrow 26.0.1, using the January 2024 NYC TLC yellow taxi file (`yellow_tripdata_2024-01.parquet`, 49,961,641 bytes, SHA-256 `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510`).

| Item | Result |
| --- | --- |
| Raw rows | 2,964,624 |
| Clean rows kept | 2,927,071 (98.733%) |
| Rows dropped | 37,553 (1.267%) |
| Days in daily summary | 31 |
| Total fare / tips / amount | $54,572,364.01 / $9,886,855.97 / $80,319,516.57 |
| Average fare / distance / duration | $18.644 / 3.2307 mi / 15.6574 min |
| Average tip rate / passengers | 0.2311 / 1.3393 |
| Busiest pickup hour | 18:00 (210,103 trips) |
| Flow run duration / tasks | 3.87 s / 4 tasks completed |
| Quality gates | 10/10 raw checks passed, 6/6 processed checks passed |

The full structured report is in [reports/run_report.json](reports/run_report.json). Raw checks cover required columns, row count, pickup window, key null rate, fare range, distance range, dropoff order, location IDs, passenger count and mean fare. Processed checks cover summary columns, daily row count, null cells, clean trip total, weighted average fare and dates inside the month.

### Bad-data drill (real failure)

A copy of the real January file was corrupted: 10 fares set to $5,000, 5 pickup timestamps set to null, 5 location IDs set to 999, 5 dropoffs set before pickup, 5 pickups moved to December 2023, 5 distances set to 1,000 miles, 5 passenger counts set to 42, and the remaining fares set to $500 (500 rows total).

Running `python -m flows.taxi_etl --month 2024-01 --source bad.parquet` exits with code 1. Nine of ten raw checks fail, no processed output is written, and `send_alert` appends a structured alert to [reports/alerts.log](reports/alerts.log). Deterministic quality-gate tasks do not retry; only the download task retries network failures. The failed check names were `row_count`, `pickup_within_month`, `key_null_rate`, `fare_range`, `distance_range`, `dropoff_after_pickup`, `location_ids`, `passenger_count`, `avg_fare`.

## Run it

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt

# Terminal 1: local Prefect server and UI on http://127.0.0.1:4200
.venv/bin/prefect server start --host 127.0.0.1 --port 4200

# Terminal 2: run the January 2024 ETL
PREFECT_API_URL=http://127.0.0.1:4200/api .venv/bin/python -m flows.taxi_etl --month 2024-01
```

Run against a local parquet file instead of downloading:

```bash
.venv/bin/python -m flows.taxi_etl --month 2024-01 --source path/to/file.parquet
```

`--expected-days` defaults to the calendar days in the requested month. The row-count, fare, distance and null-rate thresholds are tuned to the January 2024 yellow taxi file; other months or taxi types need their own thresholds.

### Docker Compose

```bash
docker compose up --build
```

Compose starts a Prefect server (with a health check), then the ETL container once the server is healthy. Docker was not available in the build environment, so the stack was not run locally; CI validates the Compose file. `prefect.yaml` defines the monthly deployment (`0 6 3 * *` UTC); it was not registered against a running work pool.

## Tests

Result from this build: **14 passed** (`pytest`). CI runs the same suite on Python 3.12 and validates the Compose file.

Coverage:

- raw checks pass on a valid TLC-shaped frame and fail on bad rows, too few rows and missing columns
- processed checks pass on a transformed summary, fail on bad summary values, and default to the calendar month length (including leap February)
- `assert_checks` raises `DataQualityError` with the failed names
- transform filters invalid rows, aggregates by day, and handles zero-fare rows without infinite tip rates
- the full flow succeeds on a good parquet and writes the summary and report
- the full flow fails on bad raw data, writes an alert and writes no processed output
- the full flow fails on bad processed data and logs a processed-stage alert
- a Prefect task with retries recovers after a transient failure

## How it works

1. `extract_trips` uses a cached parquet if it is at least 1 MB, otherwise downloads from NYC TLC CloudFront to a `.part` file, checks size and replaces the destination. It retries network errors twice with jitter.
2. `validate_raw` runs ten raw data-quality checks in `flows/quality.py`, logs each `RAW CHECK PASS/FAIL`, and raises `DataQualityError` if any fail.
3. `transform_and_validate` filters trips to the requested month, valid timestamp order, fare in [0, 1000] and distance in [0, 500] miles, derives duration and tip rate, aggregates by day, then runs six processed checks.
4. `publish_outputs` writes `data/processed/daily_summary_<month>.parquet` and `reports/run_report.json`.
5. On failure, the flow finds the `DataQualityError`, calls `send_alert` to append a JSON alert to `reports/alerts.log` and log an error, then re-raises so Prefect marks the run failed and the CLI exits with code 1.

## Limits and notes

- Checks are heuristic rules tuned to this dataset, not a formal schema registry.
- Alerts are local structured log records; no email, Slack or paging block is configured.
- Docker Compose and deployment registration were not executed here.
- Data is not committed; the raw parquet is downloaded on first run. Local Prefect UI screenshot is from `127.0.0.1:4200`.

## Project structure

```text
data-quality-orchestration/
├── flows/
│   ├── quality.py          # Raw and processed data-quality checks
│   ├── transform.py        # Filtering and daily aggregation
│   └── taxi_etl.py         # Prefect flow, tasks, retries, alerts, CLI
├── tests/                  # pytest suite (14 tests)
├── reports/
│   ├── run_report.json     # Real successful run report
│   └── alerts.log          # Real bad-data drill alert
├── docs/prefect-run.png    # Prefect UI screenshot with real task logs
├── .github/workflows/ci.yml
├── Dockerfile
├── docker-compose.yml
├── prefect.yaml
├── requirements.txt
├── requirements-dev.txt
└── pyproject.toml
```

## License

MIT © 2026 Auzzy. See [LICENSE](LICENSE).
