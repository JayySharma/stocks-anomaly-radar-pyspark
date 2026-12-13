"""yfinance ingestion -> canonical pandas frame (CLAUDE.md §1-§2).

Pure pandas; no PySpark imports here. The output frame matches
MARKET_SCHEMA column-for-column with event_ts already normalized to
naive UTC, so src/spark_processor.py can hand it to
spark.createDataFrame(pdf, schema=MARKET_SCHEMA) untouched.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yaml
import yfinance as yf

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.constants import MARKETS, THRESHOLDS_PATH, WATCHLIST_PATH  # noqa: E402

CANONICAL_COLUMNS = [
    "symbol",
    "market",
    "currency",
    "event_ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
]


def load_watchlist(path: Path = WATCHLIST_PATH) -> list[str]:
    """Read the configurable ticker watchlist. Never hard-code tickers."""
    with open(path, encoding="utf-8") as fh:
        config = yaml.safe_load(fh)
    symbols: list[str] = config["symbols"]
    if not symbols:
        raise ValueError(f"Watchlist {path} is empty")
    return symbols


def load_thresholds(path: Path = THRESHOLDS_PATH) -> dict:
    """Read anomaly thresholds and ingestion settings."""
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def classify_symbol(symbol: str) -> tuple[str, str]:
    """Derive (market, currency) from the ticker (CLAUDE.md §1).

    A `.NS` suffix means NSE India; anything else is US.
    This is the single source of that mapping — reuse it everywhere.
    """
    if symbol.upper().endswith(".NS"):
        return "IN", MARKETS["IN"]["currency"]
    return "US", MARKETS["US"]["currency"]


def normalize_index_to_utc(index: pd.DatetimeIndex, market: str) -> pd.DatetimeIndex:
    """Normalize a yfinance DatetimeIndex to naive UTC (CLAUDE.md §2).

    Daily bars (interval="1d") from yfinance are often tz-naive while
    intraday bars are tz-aware, so the naive branch is required, not
    defensive. Never tz_localize an already-aware index.
    """
    if index.tz is None:
        index = index.tz_localize(MARKETS[market]["timezone"])
    return index.tz_convert("UTC").tz_localize(None)


def _frame_for_symbol(bars: pd.DataFrame, symbol: str, market: str, currency: str) -> pd.DataFrame:
    """Reshape one symbol's OHLCV bars into the canonical column set."""
    bars = bars.dropna(how="all")
    if bars.empty:
        return pd.DataFrame(columns=CANONICAL_COLUMNS)
    event_ts = normalize_index_to_utc(pd.DatetimeIndex(bars.index), market)
    volume = pd.array(bars["Volume"].round(), dtype="Int64")
    return pd.DataFrame(
        {
            "symbol": symbol,
            "market": market,
            "currency": currency,
            "event_ts": pd.Series(event_ts, dtype="datetime64[us]").values,
            "open": bars["Open"].astype("float64").values,
            "high": bars["High"].astype("float64").values,
            "low": bars["Low"].astype("float64").values,
            "close": bars["Close"].astype("float64").values,
            "volume": volume,
        }
    )


def fetch_watchlist(
    symbols: list[str] | None = None,
    lookback_days: int | None = None,
    interval: str | None = None,
) -> pd.DataFrame:
    """Download the watchlist and return one canonical pandas frame.

    Downloads are grouped per market so each yf.download call carries a
    single exchange calendar and timezone (CLAUDE.md §2-§3).
    """
    thresholds = load_thresholds()
    symbols = symbols or load_watchlist()
    lookback_days = lookback_days or int(thresholds["lookback_days"])
    interval = interval or str(thresholds["interval"])
    start = (datetime.now(timezone.utc) - timedelta(days=lookback_days)).date()

    by_market: dict[str, list[str]] = {}
    for symbol in symbols:
        market, _ = classify_symbol(symbol)
        by_market.setdefault(market, []).append(symbol)

    frames: list[pd.DataFrame] = []
    for market, market_symbols in sorted(by_market.items()):
        currency = MARKETS[market]["currency"]
        data = yf.download(
            tickers=market_symbols,
            start=str(start),
            interval=interval,
            auto_adjust=False,  # CLAUDE.md §1: keep raw OHLC and Volume
            group_by="ticker",
            progress=False,
            threads=True,
        )
        if data is None or data.empty:
            raise RuntimeError(f"yfinance returned no data for market {market}")
        for symbol in market_symbols:
            bars = data[symbol] if isinstance(data.columns, pd.MultiIndex) else data
            frames.append(_frame_for_symbol(bars, symbol, market, currency))

    pdf = pd.concat(frames, ignore_index=True)

    # yfinance's threaded downloader occasionally drops a ticker on a
    # transient cache lock; retry stragglers one at a time before failing.
    missing = sorted(set(symbols) - set(pdf["symbol"].unique()))
    for symbol in missing:
        market, currency = classify_symbol(symbol)
        bars = yf.download(
            tickers=symbol,
            start=str(start),
            interval=interval,
            auto_adjust=False,
            group_by="column",
            progress=False,
            threads=False,
        )
        if bars is not None and not bars.empty:
            if isinstance(bars.columns, pd.MultiIndex):
                bars.columns = bars.columns.get_level_values(0)
            pdf = pd.concat(
                [pdf, _frame_for_symbol(bars, symbol, market, currency)],
                ignore_index=True,
            )

    pdf = pdf.dropna(subset=["event_ts"])
    pdf = pdf.sort_values(["market", "symbol", "event_ts"]).reset_index(drop=True)

    still_missing = set(symbols) - set(pdf["symbol"].unique())
    if still_missing:
        raise RuntimeError(f"No rows ingested for: {sorted(still_missing)}")
    return pdf[CANONICAL_COLUMNS]
