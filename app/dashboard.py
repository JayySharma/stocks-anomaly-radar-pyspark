"""Streamlit anomaly radar dashboard.

CLAUDE.md §4: this module NEVER imports pyspark, yfinance, or any ETL
helper. It reads exclusively from data/gold/market_anomalies.duckdb via
duckdb and renders with plotly. It must run on a host with no Java.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.constants import (  # noqa: E402  (stdlib-only module)
    ANOMALY_TABLE,
    DATA_QUALITY_TABLE,
    DUCKDB_PATH,
    LATEST_RUN_TABLE,
    MARKETS,
    PHYSICAL_PLAN_PATH,
)

# ---------------------------------------------------------------------------
# Visual tokens (validated reference palette, light mode)
# ---------------------------------------------------------------------------
SERIES_BLUE = "#257de0"      # categorical slot 1 — the single series hue
SERIES_BLUE_SOFT = "#9dc8f7" # sequential step 200, for volume bars
STATUS_CRITICAL = "#dc3c3d"  # price anomaly markers
STATUS_WARNING = "#fbb315"   # volume spike markers
INK_SECONDARY = "#666666"
GRIDLINE = "#e7e7e7"
BASELINE = "#c2c2c2"
FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'

MARKET_FILTER_LABELS = {
    "All": None,
    MARKETS["IN"]["label"]: "IN",
    MARKETS["US"]["label"]: "US",
}


def base_layout(fig: go.Figure, *, y_title: str = "", x_title: str = "") -> go.Figure:
    """Recessive chrome: hairline grid, thin axes, secondary-ink labels."""
    fig.update_layout(
        font=dict(family=FONT, size=13, color=INK_SECONDARY),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=10, r=10, t=36, b=10),
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
    )
    fig.update_xaxes(
        title=x_title, showgrid=False, linecolor=BASELINE, ticks="outside",
        tickcolor=BASELINE,
    )
    fig.update_yaxes(
        title=y_title, gridcolor=GRIDLINE, griddash="solid", zeroline=False,
        showline=False,
    )
    return fig


@st.cache_data(ttl=60)
def query(sql: str, params: tuple = (), _mtime: float = 0.0):
    """Run a read-only query against the gold DuckDB and return a DataFrame.

    _mtime is part of the cache key so a refreshed DB busts the cache.
    """
    con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
    try:
        return con.execute(sql, list(params)).df()
    finally:
        con.close()


def db_mtime() -> float:
    return DUCKDB_PATH.stat().st_mtime if DUCKDB_PATH.exists() else 0.0


def currency_prefix(market: str) -> str:
    return MARKETS[market]["currency_symbol"]


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------
st.set_page_config(page_title="Stocks Anomaly Radar", page_icon="📡", layout="wide")
st.title("Stocks Anomaly Radar")
st.caption("NSE + US equities · rolling 24-bar Z-score and volume-spike detection")

if not DUCKDB_PATH.exists():
    st.warning(
        "No gold data found at `data/gold/market_anomalies.duckdb`. "
        "Run the ETL first: `python src/spark_processor.py` "
        "(or trigger the Spark ETL Pipeline workflow)."
    )
    st.stop()

mtime = db_mtime()

# One filter row above everything it scopes.
filter_col, spacer = st.columns([1, 3])
with filter_col:
    market_label = st.selectbox("Market", list(MARKET_FILTER_LABELS), index=0)
market = MARKET_FILTER_LABELS[market_label]
market_clause = "" if market is None else "AND market = ?"
market_params: tuple = () if market is None else (market,)

tab_radar, tab_spark, tab_quality = st.tabs(
    ["📡 Live Anomaly Radar", "⚙️ Spark Internals & Query Plan", "✅ Data Quality Audit"]
)

# ---------------------------------------------------------------------------
# Tab 1 — Live Anomaly Radar
# ---------------------------------------------------------------------------
with tab_radar:
    latest = query(
        f"""
        SELECT * FROM (
            SELECT market, symbol, currency, event_ts, close, volume, zscore,
                   volume_ratio, risk_score, is_price_anomaly, is_volume_anomaly,
                   ROW_NUMBER() OVER (
                       PARTITION BY market, symbol ORDER BY event_ts DESC
                   ) AS rn
            FROM {ANOMALY_TABLE}
            WHERE 1=1 {market_clause}
        ) WHERE rn = 1
        ORDER BY risk_score DESC
        """,
        market_params,
        _mtime=mtime,
    )

    totals = query(
        f"""
        SELECT COUNT(DISTINCT symbol) AS symbols,
               SUM(CASE WHEN is_price_anomaly THEN 1 ELSE 0 END) AS price_anoms,
               SUM(CASE WHEN is_volume_anomaly THEN 1 ELSE 0 END) AS vol_anoms,
               MAX(event_ts) AS last_bar
        FROM {ANOMALY_TABLE}
        WHERE event_ts >= (SELECT MAX(event_ts) FROM {ANOMALY_TABLE}) - INTERVAL 30 DAY
        {market_clause}
        """,
        market_params,
        _mtime=mtime,
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Symbols tracked", int(totals["symbols"]))
    c2.metric("Price anomalies · 30d", int(totals["price_anoms"] or 0))
    c3.metric("Volume spikes · 30d", int(totals["vol_anoms"] or 0))
    c4.metric("Latest bar (UTC)", str(totals["last_bar"])[:10])

    st.subheader("Composite risk, latest bar")
    risk_fig = go.Figure(
        go.Bar(
            x=latest["symbol"],
            y=latest["risk_score"],
            marker_color=SERIES_BLUE,
            marker_line_width=0,
            width=0.55,
            customdata=latest[["zscore", "volume_ratio"]].round(2).values,
            hovertemplate=(
                "<b>%{x}</b><br>Risk %{y:.1f} / 100"
                "<br>Z-score %{customdata[0]}"
                "<br>Volume ratio %{customdata[1]}<extra></extra>"
            ),
        )
    )
    base_layout(risk_fig, y_title="Risk score (0–100)")
    risk_fig.update_layout(height=320, showlegend=False)
    st.plotly_chart(risk_fig, width="stretch")

    st.subheader("Symbol detail")
    symbol = st.selectbox("Symbol", latest["symbol"].tolist())
    sym_row = latest.loc[latest["symbol"] == symbol].iloc[0]
    sym_market = sym_row["market"]
    prefix = currency_prefix(sym_market)

    history = query(
        f"""
        SELECT event_ts, close, volume, zscore, volume_ratio,
               is_price_anomaly, is_volume_anomaly
        FROM {ANOMALY_TABLE}
        WHERE symbol = ? AND market = ?
        ORDER BY event_ts
        """,
        (symbol, sym_market),
        _mtime=mtime,
    )

    price_anoms = history[history["is_price_anomaly"]]
    vol_anoms = history[history["is_volume_anomaly"]]

    price_fig = go.Figure()
    price_fig.add_trace(
        go.Scatter(
            x=history["event_ts"], y=history["close"],
            mode="lines", name="Close",
            line=dict(color=SERIES_BLUE, width=2),
            hovertemplate=f"{prefix}%{{y:,.2f}}<extra>Close</extra>",
        )
    )
    price_fig.add_trace(
        go.Scatter(
            x=price_anoms["event_ts"], y=price_anoms["close"],
            mode="markers", name="◆ Price anomaly (|z| ≥ 3)",
            marker=dict(color=STATUS_CRITICAL, size=10, symbol="diamond",
                        line=dict(color="#ffffff", width=2)),
            hovertemplate=f"{prefix}%{{y:,.2f}}<extra>Price anomaly</extra>",
        )
    )
    price_fig.add_trace(
        go.Scatter(
            x=vol_anoms["event_ts"], y=vol_anoms["close"],
            mode="markers", name="▲ Volume spike (≥ 2.5×)",
            marker=dict(color=STATUS_WARNING, size=10, symbol="triangle-up",
                        line=dict(color="#ffffff", width=2)),
            hovertemplate="Volume %{customdata:,}<extra>Volume spike</extra>",
            customdata=vol_anoms["volume"],
        )
    )
    base_layout(
        price_fig,
        y_title=f"Close ({MARKETS[sym_market]['currency']} {prefix})",
    )
    price_fig.update_layout(height=380, title=dict(
        text=f"{symbol} · {MARKETS[sym_market]['label']}",
        font=dict(size=14, color=INK_SECONDARY),
    ))
    st.plotly_chart(price_fig, width="stretch")

    vol_colors = [
        STATUS_WARNING if flag else SERIES_BLUE_SOFT
        for flag in history["is_volume_anomaly"]
    ]
    vol_fig = go.Figure(
        go.Bar(
            x=history["event_ts"], y=history["volume"],
            marker_color=vol_colors, marker_line_width=0,
            name="Volume",
            hovertemplate="%{y:,}<extra>Volume</extra>",
        )
    )
    base_layout(vol_fig, y_title="Volume (shares)")
    vol_fig.update_layout(height=200, showlegend=False)
    st.plotly_chart(vol_fig, width="stretch")
    st.caption(
        "Volume bars in amber are spikes ≥ 2.5× the trailing 24-bar mean."
    )

    with st.expander("Data table (all values in this view)"):
        st.dataframe(history, width="stretch", hide_index=True)

    st.subheader("Recent anomalies")
    anomalies = query(
        f"""
        SELECT market, symbol, currency, event_ts, close, zscore,
               volume_ratio, risk_score, is_price_anomaly, is_volume_anomaly
        FROM {ANOMALY_TABLE}
        WHERE (is_price_anomaly OR is_volume_anomaly) {market_clause}
        ORDER BY event_ts DESC
        LIMIT 100
        """,
        market_params,
        _mtime=mtime,
    )
    if anomalies.empty:
        st.info("No anomalies in the current window. Markets are quiet.")
    else:
        st.dataframe(anomalies, width="stretch", hide_index=True)

# ---------------------------------------------------------------------------
# Tab 2 — Spark Internals & Query Plan
# ---------------------------------------------------------------------------
with tab_spark:
    run = query(f"SELECT * FROM {LATEST_RUN_TABLE}", _mtime=mtime)
    if not run.empty:
        r = run.iloc[0]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Last ETL run (UTC)", str(r["run_ts"])[:16])
        c2.metric("Rows ingested", int(r["rows_ingested"]))
        c3.metric("Rows scored (gold)", int(r["rows_gold"]))
        c4.metric("Symbols", int(r["symbols"]))

    st.subheader("Physical execution plan")
    st.caption(
        "Written by the ETL on every run via "
        "`queryExecution().executedPlan()`. Look for the Window operator "
        "partitioned by `market, symbol` with the frame "
        "`ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING` — proof that NSE and "
        "US rolling metrics never mix calendars."
    )
    if PHYSICAL_PLAN_PATH.exists():
        plan_text = PHYSICAL_PLAN_PATH.read_text(encoding="utf-8")
        window_lines = [
            line.strip() for line in plan_text.splitlines()
            if "Window" in line or "windowspecdefinition" in line.lower()
        ]
        if any("market" in ln and "symbol" in ln for ln in window_lines):
            st.success(
                "Verified: the plan's Window operator partitions by "
                "(market, symbol)."
            )
        else:
            st.warning(
                "Could not find a (market, symbol)-partitioned Window "
                "operator in the plan. Inspect it below."
            )
        with st.expander("Full physical plan", expanded=True):
            st.code(plan_text, language="text")
    else:
        st.warning("`data/gold/latest_physical_plan.txt` not found. Run the ETL.")

# ---------------------------------------------------------------------------
# Tab 3 — Data Quality Audit
# ---------------------------------------------------------------------------
with tab_quality:
    quality = query(
        f"""
        SELECT market, symbol, currency, row_count, null_close, null_volume,
               first_event_ts, last_event_ts, has_duplicates
        FROM {DATA_QUALITY_TABLE}
        WHERE 1=1 {market_clause}
        ORDER BY market, symbol
        """,
        market_params,
        _mtime=mtime,
    )

    if quality.empty:
        st.warning("No data-quality metrics found. Run the ETL.")
    else:
        checks = {
            "Null closes": int(quality["null_close"].sum()) == 0,
            "Null volumes": int(quality["null_volume"].sum()) == 0,
            "Duplicate timestamps": not bool(quality["has_duplicates"].any()),
            "Enough history for the 24-bar window":
                int(quality["row_count"].min()) >= 25,
        }
        passed = sum(checks.values())
        st.metric("Checks passed", f"{passed} / {len(checks)}")
        for name, ok in checks.items():
            if ok:
                st.success(f"✅ {name}: pass")
            else:
                st.error(f"❌ {name}: fail — see the table below")

        st.subheader("Per-symbol audit")
        st.dataframe(quality, width="stretch", hide_index=True)
        st.caption(
            "Metrics are computed by the ETL against the raw (pre-filter) "
            "ingest, so gaps show up here even when the gold table hides "
            "them."
        )
