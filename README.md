# Data Quality Orchestration — NYC Taxi ETL with Prefect

A Prefect 3 pipeline that downloads real NYC TLC yellow taxi trip data, validates it with data-quality gates, transforms it into a daily summary, validates the output again, and fails the run with a logged alert when the data is bad.

## Results from the real run

Run on 2026-12-17 against a local Prefect 3.9.8 server with Python 3.12.3, pandas 3.1.2, and PyArrow 26.0.1.

| Item | Value |
| --- | --- |
| Dataset | NYC TLC yellow taxi trip records, January 2024 |
| Source | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` |
| Raw file | 49,961,641 bytes, 19 columns |
| Raw file SHA-256 | `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510` |
| Raw rows | 2,964,624 |
| Clean rows kept | 2,927,071 (98.733%) |
| Rows dropped | 37,553 (1.267%) |
| Days in summary | 31 |
| Total fare | $54,572,364.01 |
| Total tips | $9,886,855.97 |
| Total amount | $80,319,516.57 |
| Average fare | $18.644 |
| Average distance | 3.2307 miles |
| Average duration | 15.6574 minutes |
| Average tip rate | 0.2311 |
| Average passengers | 1.3393 |
| Busiest pickup hour | 18:00 (210,103 trips) |
| Flow run duration | 3.87 s |
| Task runs | 4, all completed |
| Raw checks | 10 / 10 passed |
| Processed checks | 6 / 6 passed |

The flow run completed at 11:34:52 UTC (`meteoric-bobcat`). The local Prefect UI showed the run at `http://127.0.0.1:4200/runs/flow-run/73d8bb03-22e5-45f9-ac54-b05927210d9d`.

![Prefect flow run with real task logs](docs/prefect-run.png)

The screenshot shows the completed flow run, the four-task graph, and the real task logs: extraction of 2,964,624 rows, all raw checks, the transform totals, and the processed checks.

### Raw check results (real run)

| Check | Observed | Expectation | Result |
| --- | --- | --- | --- |
| `required_columns` | 19 columns | all 19 TLC columns present | PASS |
| `row_count` | 2,964,624 rows | >= 2,500,000 rows | PASS |
| `pickup_within_month` | 99.9994% inside 2024-01 | >= 99.9% | PASS |
| `key_null_rate` | max 0.0000% | <= 0.1% nulls in key columns | PASS |
| `fare_range` | 99.9902% in [-100, 1000] | >= 99.5% | PASS |
| `distance_range` | 99.9992% in [0, 500] | >= 99.9% | PASS |
| `dropoff_after_pickup` | 99.9981% dropoff >= pickup | >= 99.9% | PASS |
| `location_ids` | 0 null, 0 outside range | all IDs in [1, 265] | PASS |
| `passenger_count` | 4.7278% null, 0 outside [0, 9] | <= 10% nulls, values in [0, 9] | PASS |
| `avg_fare` | mean fare $18.18 | between $10 and $40 | PASS |

### Processed check results (real run)

| Check | Observed | Expectation | Result |
| --- | --- | --- | --- |
| `summary_columns` | 9 columns | all 9 summary columns present | PASS |
| `summary_row_count` | 31 rows | exactly 31 daily rows | PASS |
| `no_nulls_summary` | 0 null cells | 0 null cells | PASS |
| `trips_total` | 2,927,071 clean trips | >= 2,500,000 | PASS |
| `avg_fare_plausible` | weighted mean fare $18.64 | between $10 and $40 | PASS |
| `dates_in_month` | 31 unique days, 0 outside 2024-01 | 31 days inside 2024-01 | PASS |

### Bad-data drill (real failure)

A 500-row subset of the real January file was corrupted: 10 fares set to $5,000, 5 pickup timestamps set to null, 5 pickup location IDs set to 999, 5 dropoffs set before pickup, 5 pickups moved to December 2023, 5 distances set to 1,000 miles, 5 passenger counts set to 42, and all remaining fares set to $500. The flow was run with `--source` pointing at that file.

Result: exit code 1, 9 of 10 raw checks failed, the `validate_raw` task retried once after 1 second, the flow failed, and `send_alert` wrote `reports/alerts.log` and logged:

```text
ALERT stage=raw error=raw data-quality checks failed: row_count, pickup_within_month, key_null_rate, fare_range, distance_range, dropoff_after_pickup, location_ids, passenger_count, avg_fare
```

Failed checks: `row_count` (500 rows), `pickup_within_month` (97.6%), `key_null_rate` (1.0%), `fare_range` (98.0%), `distance_range` (99.0%), `dropoff_after_pickup` (98.0%), `location_ids` (5 outside range), `passenger_count` (5 outside range), and `avg_fare` ($590.00). No processed output was written. The full structured alert is in `reports/alerts.log`.

## Architecture

```mermaid
flowchart LR
    T["NYC TLC parquet<br/>2024-01"] --> E["extract_trips<br/>download/cache, retries=2"]
    E --> V1["validate_raw<br/>10 checks, retries=1"]
    V1 -->|pass| X["transform_and_validate<br/>filter + daily summary<br/>6 checks, retries=1"]
    V1 -->|fail| A["send_alert<br/>reports/alerts.log"]
    X -->|pass| P["publish_outputs<br/>daily_summary parquet<br/>run_report.json"]
    X -->|fail| A
    A --> F["flow fails"]
```

## How it works

**1. Prefect flow and tasks.** `flows/taxi_etl.py` defines the flow `nyc-taxi-monthly-etl` and four tasks: `extract_trips`, `validate_raw`, `transform_and_validate`, and `publish_outputs`, plus `send_alert` for failures. Prefect tracks each task run, its state, its logs, and the flow graph in the local Prefect server. The flow is a normal Python function, so it can also run without a server using Prefect's temporary server (as the tests do).

**2. Extract with retries.** `extract_trips` uses the cached parquet if it exists and is at least 1 MB; otherwise it downloads the monthly file from the NYC TLC CloudFront URL to a `.part` file, checks the size, and replaces the destination. The task is configured with `retries=2`, a 5-second delay, and jitter, so transient network errors are retried before the flow fails.

**3. Raw quality gates.** `flows/quality.py` runs ten checks on the raw frame: required columns, minimum row count, pickup timestamps inside the month, null rate in key columns, fare range, distance range, dropoff after pickup, location ID range, passenger count range, and mean fare. Each check returns a `CheckResult` with the observed value and the expectation. `validate_raw` logs every check as `RAW CHECK PASS` or `RAW CHECK FAIL`, then calls `assert_checks`, which raises `DataQualityError` if any check failed. The task has `retries=1`, so a failed gate is retried once before the flow fails.

**4. Transform.** `flows/transform.py` keeps only rows where the pickup is inside the requested month, dropoff is not before pickup, fare is in [0, 1000], and distance is in [0, 500] miles. It adds `pickup_date`, `duration_minutes`, and `tip_rate` (tip divided by fare, undefined for zero-fare trips), then groups by pickup date to produce trips, total fare, average fare, average distance, average duration, average tip rate, total tips, and total amount. The real run dropped 37,553 rows (1.267%) and kept 2,927,071.

**5. Processed quality gates.** `transform_and_validate` runs six checks on the daily summary: required summary columns, exactly `expected_days` rows (31 for January), no null cells, total clean trips above the minimum, weighted average fare between $10 and $40, and all dates inside the month with the expected number of unique days. If any fail, the task raises `DataQualityError` with stage `processed`.

**6. Publish and alert.** `publish_outputs` writes `data/processed/daily_summary_<month>.parquet` and `reports/run_report.json` with the stats and every check result. If any stage raises, the flow catches the error, finds the `DataQualityError` in the exception chain, calls `send_alert`, which appends a JSON line to `reports/alerts.log` and logs an `ALERT` message, then re-raises so the Prefect flow run is marked failed and the CLI exits with code 1.

**7. Scheduling and Docker.** `prefect.yaml` defines a deployment `nyc-taxi-monthly` with a monthly cron schedule (`0 6 3 * *` UTC). `Dockerfile` builds an image with the flow code and dependencies. `docker-compose.yml` starts a Prefect server and an ETL container that talks to it over the Compose network. Docker was not available in the build environment, so the Compose setup is included but unverified; the native Prefect server run is verified.

**8. CI.** `.github/workflows/ci.yml` runs `pytest` on Python 3.12 for pushes to `main` and pull requests. The tests use synthetic parquet files and Prefect's temporary server, so they need no network access and no external Prefect server.

## Run it

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt

# Terminal 1: start the local Prefect server and UI on http://127.0.0.1:4200
.venv/bin/prefect server start --host 127.0.0.1 --port 4200

# Terminal 2: run the real January 2024 ETL
PREFECT_API_URL=http://127.0.0.1:4200/api .venv/bin/python -m flows.taxi_etl --month 2024-01

# Run the tests
.venv/bin/pytest
```

Run against a local parquet file instead of downloading:

```bash
PREFECT_API_URL=http://127.0.0.1:4200/api .venv/bin/python -m flows.taxi_etl \
  --month 2024-01 --source path/to/file.parquet
```

Docker Compose (not run in this environment):

```bash
docker compose up --build
```

## Tests

Result from this build: **13 passed** (`pytest`, 8.91 s).

Coverage:

- raw checks pass on a valid TLC-shaped frame and fail on bad rows, too few rows, and missing columns
- processed checks pass on a transformed summary and fail on bad summary values
- `assert_checks` raises `DataQualityError` with the failed check names
- transform filters invalid rows, aggregates by day, and handles zero-fare rows without infinite tip rates
- the full flow succeeds on a good parquet and writes the summary and report
- the full flow fails on bad raw data, retries the validation task, writes an alert, and writes no processed output
- the full flow fails on bad processed data and logs a processed-stage alert
- a Prefect task with `retries=2` recovers after a transient failure on the second attempt

## Project structure

```text
data-quality-orchestration/
├── flows/
│   ├── quality.py          # Raw and processed data-quality checks
│   ├── transform.py        # Filtering and daily aggregation
│   └── taxi_etl.py         # Prefect flow, tasks, retries, alerts, CLI
├── tests/                  # pytest suite (13 tests)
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

`data/` is ignored by Git; the raw parquet is downloaded on first run and the processed summary is recreated by the flow.

## Limits and notes

- **Thresholds are tuned to this dataset.** The row-count, null-rate, fare, distance, and average-fare thresholds fit the January 2024 yellow taxi file. A different month or taxi type (green, FHV, HVFHV) would need its own thresholds.
- **Heuristic checks, not a schema registry.** The checks catch missing columns, bad ranges, bad timestamps, and distribution shifts, but they do not validate every column or enforce a formal schema.
- **Alerts are local log records.** `send_alert` writes a structured line to `reports/alerts.log` and logs an error in Prefect. It does not send email, Slack, or paging notifications. A production setup would attach a Prefect notification block or automation.
- **Docker Compose is unverified.** Docker was not available in this environment. The Dockerfile and Compose file are included for local use but were not built or run.
- **Deployment is not registered.** `prefect.yaml` is included, but no deployment was registered against a work pool and the cron schedule was not run.
- **Local UI only.** The Prefect server and UI ran on `127.0.0.1:4200`; the screenshot is from that local run. There is no public Prefect URL.
- **Data is not committed.** The 49.96 MB raw parquet and the processed summary are ignored by Git.

## Verification notes

- All numbers in this README come from the real run recorded in `reports/run_report.json` and the real bad-data drill recorded in `reports/alerts.log`.
- The Prefect UI screenshot was taken from the local Prefect server after the successful run.
- The test suite passed with exit code 0. Prefect prints a harmless logging teardown traceback from its temporary server on process exit; it does not affect the test result.
- Docker Compose, deployment registration, and scheduled runs were not executed.
