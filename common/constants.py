"""Shared constants for both the ETL and the dashboard.

CLAUDE.md §4: this module imports nothing beyond the stdlib, because the
dashboard host has no PySpark, pandas, or yfinance installed.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
GOLD_DIR = DATA_DIR / "gold"
DUCKDB_PATH = GOLD_DIR / "market_anomalies.duckdb"
PHYSICAL_PLAN_PATH = GOLD_DIR / "latest_physical_plan.txt"

WATCHLIST_PATH = ROOT / "config" / "watchlist.yaml"
THRESHOLDS_PATH = ROOT / "config" / "thresholds.yaml"

ANOMALY_TABLE = "market_anomalies"
LATEST_RUN_TABLE = "latest_run"
DATA_QUALITY_TABLE = "data_quality"

# Market metadata. Keys are the only legal values of the `market` column.
MARKETS: dict[str, dict[str, str]] = {
    "IN": {
        "currency": "INR",
        "currency_symbol": "₹",  # ₹
        "timezone": "Asia/Kolkata",
        "label": "India (NSE - INR)",
    },
    "US": {
        "currency": "USD",
        "currency_symbol": "$",
        "timezone": "America/New_York",
        "label": "US (NASDAQ/NYSE - USD)",
    },
}
