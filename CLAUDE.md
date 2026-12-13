# Stocks Anomaly Radar (PySpark + Streamlit)

Decoupled anomaly-detection pipeline for Indian (NSE) and US equities.
A PySpark ETL job pulls daily bars via yfinance, computes rolling Z-score
and volume-spike anomalies, and writes Parquet + DuckDB outputs. A separate
Streamlit dashboard reads only the DuckDB summary. The two halves never
share a Python environment.

These rules are mandatory. Do not relax them without updating this file.

## 1. Tracked universe

- The watchlist is configurable and lives in `config/watchlist.yaml`.
  Never hard-code tickers inside `src/` or `app/` modules.
- Default watchlist:
  - India (NSE): `RELIANCE.NS`, `TCS.NS`, `HDFCBANK.NS`, `INFY.NS`, `ICICIBANK.NS`
  - US: `AAPL`, `MSFT`, `NVDA`, `GOOGL`, `AMZN`
- Market is derived from the ticker: a `.NS` suffix means `market = "IN"`,
  `currency = "INR"`; anything else means `market = "US"`, `currency = "USD"`.
  Put this mapping in one function (`src/ingest.py::classify_symbol`) and
  reuse it everywhere.
- Data source is `yfinance` only. Download with `auto_adjust=False`,
  `group_by="ticker"`, and keep the raw `Volume` column. Do not add a second
  data vendor.

## 2. Strict schema and metadata

Every DataFrame written to `data/raw/` or consumed by anomaly logic MUST match
the canonical schema in `src/schemas.py`:

```python
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType, LongType,
)

MARKET_SCHEMA = StructType([
    StructField("symbol",   StringType(),    nullable=False),
    StructField("market",   StringType(),    nullable=False),  # "IN" | "US"
    StructField("currency", StringType(),    nullable=False),  # "INR" | "USD"
    StructField("event_ts", TimestampType(), nullable=False),  # UTC
    StructField("open",     DoubleType(),    nullable=True),
    StructField("high",     DoubleType(),    nullable=True),
    StructField("low",      DoubleType(),    nullable=True),
    StructField("close",    DoubleType(),    nullable=True),
    StructField("volume",   LongType(),      nullable=True),
])
```

- Build Spark DataFrames with `spark.createDataFrame(pdf, schema=MARKET_SCHEMA)`.
  Never let Spark infer the schema from pandas.
- `event_ts` is normalized to UTC before it reaches Spark. Check `idx.tz`:
  if naive (`None`), call `tz_localize` with the exchange timezone
  (`Asia/Kolkata` for `IN`, `America/New_York` for `US`) first; then
  convert with `tz_convert("UTC").tz_localize(None)`. Set
  `spark.sql.session.timeZone=UTC` on the SparkSession.
  Daily bars (`interval="1d"`) from yfinance are often naive while intraday
  bars are tz-aware, so this branch is required, not defensive.
  Never call `tz_localize` on an already-aware index.
- Validate on read and on write: `assert df.schema == MARKET_SCHEMA` (or a
  field-by-field comparison that ignores nullability metadata). Fail the job
  on mismatch; do not coerce silently.
- Do not add columns to the raw schema. Derived columns (`zscore`,
  `volume_ratio`, `is_anomaly`, etc.) live only in gold tables.

## 3. Window partitioning

NSE and US trading calendars do not overlap and have different holidays.
A window keyed on `symbol` alone, or on time, would mix calendars and skew
rolling statistics. Therefore:

```python
from pyspark.sql import Window

ROLLING_WINDOW = (
    Window.partitionBy("market", "symbol")
          .orderBy("event_ts")
          .rowsBetween(-24, -1)
)
```

- Every rolling metric (Z-score of close, rolling mean/std of volume,
  volume-spike ratio) MUST use `rolling_window()` from
  `src/spark_processor.py`. It is a function, not a module constant,
  because PySpark 4 requires an active SparkSession before a WindowSpec
  can be built.
- Partition key is always the tuple `("market", "symbol")`, in that order.
- Order is always `event_ts`. Never order by a string date or by row index.
- Frame is `rowsBetween(-24, -1)`: the 24 prior bars, excluding the current
  row, so the current bar is never compared against itself.
  Do not use `rangeBetween` (time-based frames would span exchange holidays).
- Rows with fewer than 24 prior bars produce null statistics and must be
  filtered out before flagging anomalies, not filled.
- Anomaly definitions (defaults, overridable from `config/thresholds.yaml`):
  - Price Z-score: `|close - mean| / stddev >= 3.0`
  - Volume spike: `volume / mean(volume) >= 2.5`
- Composite risk scoring (0-100) is computed with a vectorized
  `@pandas_udf` (`src/spark_processor.py::make_risk_udf`), never a row-wise
  Python UDF: 60% price stress + 40% volume stress, each as a
  threshold-multiple capped at 2x.

## 4. Decoupled hosting

The dashboard must run on a host with no Java and no PySpark installed.

- `app/dashboard.py` and anything under `app/` MUST NOT import `pyspark`,
  `yfinance`, or `pandas`-based ETL helpers. The dashboard reads exclusively
  from `data/gold/market_anomalies.duckdb` via `duckdb` and renders with
  `plotly`. A CI check greps `app/` for `pyspark` and fails on any hit.
- `src/` MUST NOT import `streamlit`.
- Two dependency files, never merged:
  - `requirements.txt` (dashboard only): `streamlit`, `duckdb`, `plotly`.
  - `requirements-etl.txt` (ETL only): `pyspark`, `yfinance`, `pandas`,
    `pyarrow`, `duckdb`, `pyyaml`.
- Shared constants that both halves need (market codes, table names, paths)
  go in `common/constants.py`, which imports nothing beyond the stdlib.
- Entry points:
  - ETL: `python src/spark_processor.py` (installs from `requirements-etl.txt`,
    needs Java 17+)
  - Dashboard: `streamlit run app/dashboard.py` (installs from `requirements.txt`)
- CI: `.github/workflows/spark_etl_pipeline.yml` runs the ETL on
  `workflow_dispatch` plus weekday crons `30 10 * * 1-5` (post-NSE close)
  and `30 21 * * 1-5` (post-US close) UTC, on Temurin Java 17, and commits
  `data/gold/` with `[skip ci]`.

## 5. Observability

Every ETL run writes three artifacts. A run that skips any of them is a failed run.

1. **Raw Parquet, partitioned by market**
   `data/raw/market=IN/...` and `data/raw/market=US/...`
   Written with `df.write.mode("overwrite").partitionBy("market").parquet("data/raw")`.
   Partition column is `market` only; do not also partition by `symbol`
   (ten tiny files per run is worse than two).

2. **Gold DuckDB summary**
   `data/gold/market_anomalies.duckdb`
   Written by collecting the gold DataFrame to pandas and inserting via the
   `duckdb` Python API (`CREATE OR REPLACE TABLE market_anomalies AS SELECT * FROM df`).
   Tables, at minimum:
   - `market_anomalies`: one row per (market, symbol, event_ts) with
     `close`, `volume`, `zscore`, `volume_ratio`, `risk_score`,
     `is_price_anomaly`, `is_volume_anomaly`, `run_ts`.
   - `latest_run`: single row with `run_ts`, `rows_ingested`, `rows_gold`,
     `symbols`, `price_anomalies`, `volume_anomalies`.
   - `data_quality`: per-symbol audit metrics (row counts, null counts,
     first/last timestamps, duplicate flag) computed against the raw ingest.
   The dashboard queries only these tables. Do not point it at Parquet.

3. **Spark physical plan**
   `data/gold/latest_physical_plan.txt`
   Capture the plan of the final gold DataFrame, before the pandas
   collection, with:
   ```python
   plan = gold_df._jdf.queryExecution().executedPlan().toString()
   Path("data/gold/latest_physical_plan.txt").write_text(plan, encoding="utf-8")
   ```
   Overwrite on every run. The dashboard shows this file verbatim in an
   "Execution plan" expander so window partitioning can be verified visually
   (look for `Window [... partitionBy market, symbol ...]` and
   `rowsBetween(-24, -1)` or the equivalent `ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING`).

## Repository layout

```
.
├── CLAUDE.md
├── requirements.txt            # dashboard: streamlit, duckdb, plotly
├── requirements-etl.txt        # etl: pyspark, yfinance, pandas, pyarrow, duckdb, pyyaml
├── .github/
│   └── workflows/
│       └── spark_etl_pipeline.yml
├── config/
│   ├── watchlist.yaml
│   └── thresholds.yaml
├── common/
│   └── constants.py            # stdlib only, shared by both halves
├── src/
│   ├── ingest.py               # watchlist, classify_symbol, yfinance -> pandas, UTC
│   ├── schemas.py              # MARKET_SCHEMA, assert_schema
│   └── spark_processor.py      # entry point: ROLLING_WINDOW, pandas_udf risk,
│                               # parquet/duckdb/physical-plan sinks
├── app/
│   └── dashboard.py            # no pyspark, ever
├── data/
│   ├── raw/market=IN/ ...      # gitignored
│   ├── raw/market=US/ ...      # gitignored
│   └── gold/                   # tracked in git
│       ├── market_anomalies.duckdb
│       └── latest_physical_plan.txt
└── tests/
```

`data/raw/` is gitignored; `data/gold/` is tracked in git so GitHub Actions
can commit updated DuckDB and execution plan artifacts for Streamlit
Community Cloud, which deploys straight from the repo and has no other way
to receive data.

## Conventions

- Python 3.11+. Type hints on every public function.
- Spark local mode is fine: `SparkSession.builder.master("local[*]")`.
  Always set `spark.sql.session.timeZone` to `UTC` and
  `spark.sql.shuffle.partitions` to a small number (4) for this data size:
  the 200-partition default would spawn ~196 empty tasks per shuffle on a
  10-symbol universe.
- Local Windows runs go through `scripts/run_etl_local.ps1`, which points
  JAVA_HOME at the portable Temurin JDK 17 under `~\.jdks` and HADOOP_HOME
  at `~\.hadoop` (winutils.exe + hadoop.dll, required for local Parquet
  writes on Windows). CI on ubuntu needs neither.
- Tests use a session-scoped local SparkSession fixture and a fixed pandas
  frame; no network calls in tests. Mock `yfinance.download`.
- Run `pytest tests/` and the `app/` import check before claiming the ETL works.
- Dates in logs and filenames are ISO 8601 UTC.
  