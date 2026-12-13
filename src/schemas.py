"""Canonical market-data schema (CLAUDE.md §2).

Every DataFrame written to data/raw/ or consumed by anomaly logic must
match MARKET_SCHEMA exactly. Validation ignores nullability metadata but
nothing else; a mismatch fails the job instead of coercing silently.
"""

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MARKET_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("market", StringType(), nullable=False),  # "IN" | "US"
        StructField("currency", StringType(), nullable=False),  # "INR" | "USD"
        StructField("event_ts", TimestampType(), nullable=False),  # UTC
        StructField("open", DoubleType(), nullable=True),
        StructField("high", DoubleType(), nullable=True),
        StructField("low", DoubleType(), nullable=True),
        StructField("close", DoubleType(), nullable=True),
        StructField("volume", LongType(), nullable=True),
    ]
)


def assert_schema(df: DataFrame, expected: StructType = MARKET_SCHEMA) -> None:
    """Fail loudly when a DataFrame drifts from the canonical schema.

    Compares field names and data types in order, ignoring nullability
    (Spark readers routinely widen nullability on round-trips).
    """
    actual = [(f.name, f.dataType) for f in df.schema.fields]
    wanted = [(f.name, f.dataType) for f in expected.fields]
    if actual != wanted:
        raise ValueError(
            "Schema mismatch (CLAUDE.md §2 forbids coercion):\n"
            f"  expected: {wanted}\n"
            f"  actual:   {actual}"
        )
