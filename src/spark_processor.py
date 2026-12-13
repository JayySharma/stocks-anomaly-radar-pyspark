"""PySpark ETL: ingest -> raw Parquet -> rolling anomalies -> gold DuckDB.

Entry point: python src/spark_processor.py (CLAUDE.md §4).

Every run writes the three observability artifacts (CLAUDE.md §5):
  1. data/raw/market=.../  partitioned Parquet
  2. data/gold/market_anomalies.duckdb
  3. data/gold/latest_physical_plan.txt
A run that skips any of them is a failed run.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Spark workers must use this exact interpreter (critical on Windows,
# where the default `python` launcher may not exist).
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import duckdb
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType

from common.constants import (  # noqa: E402
    ANOMALY_TABLE,
    DATA_QUALITY_TABLE,
    DUCKDB_PATH,
    GOLD_DIR,
    LATEST_RUN_TABLE,
    PHYSICAL_PLAN_PATH,
    RAW_DIR,
)
from src.ingest import fetch_watchlist, load_thresholds
from src.schemas import MARKET_SCHEMA, assert_schema

WINDOW_SIZE = 24


def rolling_window():
    """The one rolling window spec (CLAUDE.md §3).

    Partition by (market, symbol) ordered by event_ts with the 24 prior
    bars excluding the current row, so the non-overlapping NSE and US
    trading calendars never skew each other's rolling metrics.

    A function rather than a module constant because PySpark 4 requires an
    active SparkSession before a WindowSpec can be built.
    """
    return (
        Window.partitionBy("market", "symbol")
        .orderBy("event_ts")
        .rowsBetween(-WINDOW_SIZE, -1)
    )


def build_spark() -> SparkSession:
    """Local SparkSession tuned for this small, two-market batch."""
    return (
        SparkSession.builder.appName("stocks-anomaly-radar")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")  # CLAUDE.md §2
        # Small batch: 4 shuffle partitions beats the 200 default by avoiding
        # ~196 empty tasks per exchange/shuffle on a 10-symbol universe.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def make_risk_udf(price_z_threshold: float, volume_spike_threshold: float):
    """Vectorized composite risk score, 0-100.

    A @pandas_udf executes once per Arrow batch instead of once per row:
    the two input Series arrive as contiguous arrays and the arithmetic
    below is pure NumPy, so scoring stays vectorized end to end.

    Score = 60% price stress + 40% volume stress, each component measured
    as a multiple of its own anomaly threshold and capped at 2x, scaled so
    that sitting exactly at both thresholds scores 50.
    """

    @F.pandas_udf(DoubleType())
    def composite_risk_score(zscore: pd.Series, volume_ratio: pd.Series) -> pd.Series:
        price_component = (zscore.abs() / price_z_threshold).clip(upper=2.0)
        volume_component = (
            volume_ratio.fillna(0.0) / volume_spike_threshold
        ).clip(lower=0.0, upper=2.0)
        raw = 0.6 * price_component + 0.4 * volume_component
        return (raw * 50.0).clip(0.0, 100.0)

    return composite_risk_score


def compute_gold(df: DataFrame, thresholds: dict, run_ts: datetime) -> DataFrame:
    """Rolling Z-score, volume-spike ratio, flags, and composite risk."""
    price_z = float(thresholds["price_zscore_threshold"])
    volume_spike = float(thresholds["volume_spike_threshold"])
    risk_udf = make_risk_udf(price_z, volume_spike)

    window = rolling_window()
    stats = (
        df.withColumn("prior_bars", F.count(F.lit(1)).over(window))
        .withColumn("mean_close", F.mean("close").over(window))
        .withColumn("std_close", F.stddev_samp("close").over(window))
        .withColumn("mean_volume", F.mean("volume").over(window))
    )

    # CLAUDE.md §3: rows with an incomplete lookback window are filtered
    # out, never filled.
    full_window = stats.filter(F.col("prior_bars") == WINDOW_SIZE)

    scored = (
        full_window.withColumn(
            "zscore",
            F.when(
                F.col("std_close") > 0,
                (F.col("close") - F.col("mean_close")) / F.col("std_close"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "volume_ratio",
            F.when(
                F.col("mean_volume") > 0,
                F.col("volume") / F.col("mean_volume"),
            ).otherwise(F.lit(None).cast(DoubleType())),
        )
        .withColumn("is_price_anomaly", F.abs(F.col("zscore")) >= F.lit(price_z))
        .withColumn(
            "is_volume_anomaly",
            F.coalesce(F.col("volume_ratio") >= F.lit(volume_spike), F.lit(False)),
        )
        .withColumn("risk_score", risk_udf(F.col("zscore"), F.col("volume_ratio")))
        .withColumn("run_ts", F.lit(run_ts))
    )

    return scored.select(
        "market",
        "symbol",
        "currency",
        "event_ts",
        "close",
        "volume",
        "zscore",
        "volume_ratio",
        "risk_score",
        "is_price_anomaly",
        "is_volume_anomaly",
        "run_ts",
    )


def compute_quality(df: DataFrame, run_ts: datetime) -> DataFrame:
    """Per-symbol audit metrics for the Data Quality tab."""
    return (
        df.groupBy("market", "symbol", "currency")
        .agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum(F.col("close").isNull().cast("int")).alias("null_close"),
            F.sum(F.col("volume").isNull().cast("int")).alias("null_volume"),
            F.min("event_ts").alias("first_event_ts"),
            F.max("event_ts").alias("last_event_ts"),
            F.countDistinct("event_ts").alias("distinct_event_ts"),
        )
        .withColumn("has_duplicates", F.col("distinct_event_ts") < F.col("row_count"))
        .withColumn("run_ts", F.lit(run_ts))
        .orderBy("market", "symbol")
    )


def write_physical_plan(gold_df: DataFrame, path: Path) -> None:
    """Persist Spark's executed physical plan (CLAUDE.md §5.3)."""
    plan = gold_df._jdf.queryExecution().executedPlan().toString()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(plan, encoding="utf-8")


def write_duckdb(
    gold_pdf: pd.DataFrame,
    quality_pdf: pd.DataFrame,
    run_summary: pd.DataFrame,
    path: Path,
) -> None:
    """Replace the gold DuckDB tables atomically within one connection."""
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        con.register("gold_view", gold_pdf)
        con.register("quality_view", quality_pdf)
        con.register("run_view", run_summary)
        con.execute(
            f"CREATE OR REPLACE TABLE {ANOMALY_TABLE} AS SELECT * FROM gold_view"
        )
        con.execute(
            f"CREATE OR REPLACE TABLE {DATA_QUALITY_TABLE} AS SELECT * FROM quality_view"
        )
        con.execute(
            f"CREATE OR REPLACE TABLE {LATEST_RUN_TABLE} AS SELECT * FROM run_view"
        )
    finally:
        con.close()


def main() -> None:
    run_ts = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    thresholds = load_thresholds()

    print("[1/5] Ingesting watchlist via yfinance ...")
    pdf = fetch_watchlist()
    print(f"      {len(pdf)} rows, {pdf['symbol'].nunique()} symbols")

    spark = build_spark()
    try:
        df = spark.createDataFrame(pdf, schema=MARKET_SCHEMA)
        assert_schema(df)  # CLAUDE.md §2: fail on drift, never coerce

        print("[2/5] Writing raw Parquet partitioned by market ...")
        df.write.mode("overwrite").partitionBy("market").parquet(str(RAW_DIR))

        print("[3/5] Computing rolling anomalies and composite risk ...")
        gold_df = compute_gold(df, thresholds, run_ts).cache()
        quality_df = compute_quality(df, run_ts)

        print("[4/5] Capturing physical execution plan ...")
        write_physical_plan(gold_df, PHYSICAL_PLAN_PATH)

        gold_pdf = gold_df.toPandas()
        quality_pdf = quality_df.toPandas()

        run_summary = pd.DataFrame(
            {
                "run_ts": [run_ts],
                "rows_ingested": [len(pdf)],
                "rows_gold": [len(gold_pdf)],
                "symbols": [int(pdf["symbol"].nunique())],
                "price_anomalies": [int(gold_pdf["is_price_anomaly"].sum())],
                "volume_anomalies": [int(gold_pdf["is_volume_anomaly"].sum())],
            }
        )

        print("[5/5] Writing gold DuckDB tables ...")
        write_duckdb(gold_pdf, quality_pdf, run_summary, DUCKDB_PATH)
    finally:
        spark.stop()

    print(
        f"Done. gold={DUCKDB_PATH.relative_to(ROOT)} "
        f"plan={PHYSICAL_PLAN_PATH.relative_to(ROOT)} "
        f"rows_gold={len(gold_pdf)} "
        f"price_anomalies={int(gold_pdf['is_price_anomaly'].sum())} "
        f"volume_anomalies={int(gold_pdf['is_volume_anomaly'].sum())}"
    )


if __name__ == "__main__":
    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    main()
