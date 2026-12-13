# 📡 Stocks Anomaly Radar

[![Spark ETL Pipeline](https://github.com/JayySharma/stocks-anomaly-radar-pyspark/actions/workflows/spark_etl_pipeline.yml/badge.svg)](https://github.com/JayySharma/stocks-anomaly-radar-pyspark/actions/workflows/spark_etl_pipeline.yml)

Cross-market anomaly detection for **Indian (NSE) and US equities**, built as a
fully decoupled pipeline: **PySpark 4** does the heavy lifting on a schedule,
**DuckDB** artifacts committed to git are the handoff, and a **Streamlit**
dashboard serves them with zero infrastructure — no Spark, no Java, no
database server in production.

```
                ┌─────────────── GitHub Actions (Java 17, weekday crons) ───────────────┐
 yfinance ────▶ │  PySpark 4 ETL                                                        │
 10 tickers     │  • strict StructType schema (fail-fast, never coerced)                │
 NSE + US       │  • rolling Z-score + volume spikes over (market, symbol) windows      │
                │  • vectorized @pandas_udf composite risk score                        │
                └──────┬──────────────────────┬─────────────────────────┬───────────────┘
                       ▼                      ▼                         ▼
              data/raw/market=…/      data/gold/*.duckdb      latest_physical_plan.txt
              (Parquet, gitignored)   (committed [skip ci])   (committed [skip ci])
                                              │
                                              ▼
                               Streamlit Community Cloud dashboard
                               (streamlit + duckdb + plotly ONLY)
```

## Why windows are keyed on (market, symbol)

NSE and US trading calendars never overlap and have different holidays. A
rolling window keyed on symbol or time alone would mix the two calendars and
skew every rolling statistic. Every metric therefore runs over:

```python
Window.partitionBy("market", "symbol").orderBy("event_ts").rowsBetween(-24, -1)
```

The 24 **prior** bars, excluding the current one, so a bar is never compared
against itself — and `rowsBetween` (not `rangeBetween`) so exchange holidays
can't stretch the frame. The ETL writes Spark's physical execution plan to
`data/gold/latest_physical_plan.txt` on every run, and the dashboard verifies
the `Window [partitionBy market, symbol ... ROWS BETWEEN 24 PRECEDING AND 1
PRECEDING]` operator on screen.

## Engineering highlights

- **Decoupled hosting**: `app/dashboard.py` never imports PySpark. Two
  dependency files — `requirements.txt` (dashboard) vs `requirements-etl.txt`
  (Spark) — so the dashboard deploys on hosts with no JVM.
- **Strict schema**: one canonical `StructType` (`src/schemas.py`), asserted
  on read and write; timestamps normalized to UTC from both tz-naive and
  tz-aware yfinance indexes (Asia/Kolkata vs America/New_York).
- **Vectorized scoring**: composite risk (60% price stress, 40% volume
  stress) via `@pandas_udf`, executing per Arrow batch instead of per row.
- **Right-sized Spark**: `spark.sql.shuffle.partitions=4` for a 10-symbol
  batch — the 200 default would spawn ~196 empty tasks per shuffle.
- **Zero-cost serving**: GitHub Actions commits refreshed DuckDB + plan
  artifacts with `[skip ci]` after each market close (10:30 UTC post-NSE,
  21:30 UTC post-US); Streamlit Cloud redeploys straight from the repo.

## Dashboard

Three tabs, with a market filter (All / India NSE-INR / US-USD) and prices in
native currency:

1. **Live Anomaly Radar** — composite risk per symbol, price history with
   anomaly markers, volume spikes, recent-anomaly feed.
2. **Spark Internals & Query Plan** — run stats and the verbatim physical
   plan, with the window-partitioning check surfaced.
3. **Data Quality Audit** — per-symbol row counts, null and duplicate
   checks, freshness.

## Run locally

```bash
# ETL (needs Java 17+)
python -m venv .venv && .venv/bin/pip install -r requirements-etl.txt
.venv/bin/python src/spark_processor.py

# Dashboard (no Java needed)
python -m venv .venv-app && .venv-app/bin/pip install -r requirements.txt
.venv-app/bin/streamlit run app/dashboard.py
```

On Windows, `scripts/run_etl_local.ps1` sets JAVA_HOME/HADOOP_HOME
(portable JDK 17 + winutils) and runs the ETL.

Watchlist and thresholds live in `config/`; engineering rules in
[CLAUDE.md](CLAUDE.md).
