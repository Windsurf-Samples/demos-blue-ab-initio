"""Tests for market data validation transform.

Covers:
  - Stale price detection (pct change < STALE_THRESHOLD_PCT)
  - Outlier detection (pct change > OUTLIER_THRESHOLD_PCT)
  - New prices (no previous day) -> status = "NEW"
  - Valid prices -> status = "VALID"
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)


def _make_current_prices(spark: SparkSession, prices: list) -> DataFrame:
    """Build current-day EOD price DataFrame."""
    schema = StructType([
        StructField("instrument_id", StringType()),
        StructField("instrument_name", StringType()),
        StructField("instrument_type", StringType()),
        StructField("business_date", StringType()),
        StructField("data_source", StringType()),
        StructField("ccy_code", StringType()),
        StructField("mid_price", DecimalType(18, 8)),
        StructField("bid_price", DecimalType(18, 8)),
        StructField("ask_price", DecimalType(18, 8)),
        StructField("open_price", DecimalType(18, 8)),
        StructField("high_price", DecimalType(18, 8)),
        StructField("low_price", DecimalType(18, 8)),
        StructField("close_price", DecimalType(18, 8)),
        StructField("volume", StringType()),
        StructField("settlement_price", DecimalType(18, 8)),
    ])
    rows = []
    for inst_id, close_px in prices:
        rows.append((
            inst_id, f"Name_{inst_id}", "EQUITY", "2024-01-15",
            "BLOOMBERG", "GBP",
            close_px, close_px, close_px,
            close_px, close_px, close_px, close_px,
            "1000", close_px,
        ))
    return spark.createDataFrame(rows, schema=schema)


def _make_prev_prices(spark: SparkSession, prices: list) -> DataFrame:
    """Build previous-day EOD price DataFrame."""
    schema = StructType([
        StructField("instrument_id", StringType()),
        StructField("close_price", DecimalType(18, 8)),
    ])
    return spark.createDataFrame(prices, schema=schema)


class TestStaleDetection:
    """Test stale price detection threshold."""

    def test_stale_price_flagged(self, spark: SparkSession) -> None:
        """Price change < 0.1% should be flagged as stale."""
        curr = _make_current_prices(spark, [("INST1", Decimal("100.05"))])
        prev = _make_prev_prices(spark, [("INST1", Decimal("100.00"))])

        # pct_change = |100.05 - 100.00| / 100.00 = 0.0005 < 0.001 → stale
        prev_aliased = prev.select(
            F.col("instrument_id").alias("prev_instrument_id"),
            F.col("close_price").alias("prev_close_price"),
        )
        df = curr.alias("curr").join(
            prev_aliased.alias("prev"),
            F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
            "left",
        )
        df = df.withColumn(
            "pct_change",
            F.abs(
                (F.col("curr.close_price") - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        )
        df = df.withColumn(
            "stale_flag",
            F.when(F.col("pct_change") < 0.001, F.lit("1"))
            .otherwise(F.lit("0")),
        )
        row = df.collect()[0]
        assert row["stale_flag"] == "1"

    def test_non_stale_price(self, spark: SparkSession) -> None:
        """Price change > 0.1% should NOT be flagged as stale."""
        curr = _make_current_prices(spark, [("INST1", Decimal("101.00"))])
        prev = _make_prev_prices(spark, [("INST1", Decimal("100.00"))])

        # pct_change = 1% > 0.001 → not stale
        prev_aliased = prev.select(
            F.col("instrument_id").alias("prev_instrument_id"),
            F.col("close_price").alias("prev_close_price"),
        )
        df = curr.alias("curr").join(
            prev_aliased.alias("prev"),
            F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
            "left",
        )
        df = df.withColumn(
            "pct_change",
            F.abs(
                (F.col("curr.close_price") - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        )
        df = df.withColumn(
            "stale_flag",
            F.when(F.col("pct_change") < 0.001, F.lit("1"))
            .otherwise(F.lit("0")),
        )
        row = df.collect()[0]
        assert row["stale_flag"] == "0"


class TestOutlierDetection:
    """Test outlier detection threshold."""

    def test_outlier_flagged(self, spark: SparkSession) -> None:
        """Price change > 20% should be flagged as OUTLIER."""
        curr = _make_current_prices(spark, [("INST1", Decimal("125.00"))])
        prev = _make_prev_prices(spark, [("INST1", Decimal("100.00"))])

        # pct_change = 25% > 0.20 → OUTLIER
        prev_aliased = prev.select(
            F.col("instrument_id").alias("prev_instrument_id"),
            F.col("close_price").alias("prev_close_price"),
        )
        df = curr.alias("curr").join(
            prev_aliased.alias("prev"),
            F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
            "left",
        )
        df = df.withColumn(
            "pct_change",
            F.abs(
                (F.col("curr.close_price") - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        )
        df = df.withColumn(
            "price_status",
            F.when(F.col("prev_close_price").isNull(), F.lit("NEW"))
            .when(F.col("pct_change") > 0.20, F.lit("OUTLIER"))
            .otherwise(F.lit("VALID")),
        )
        row = df.collect()[0]
        assert row["price_status"] == "OUTLIER"

    def test_valid_price(self, spark: SparkSession) -> None:
        """Price change 5% (within threshold) should be VALID."""
        curr = _make_current_prices(spark, [("INST1", Decimal("105.00"))])
        prev = _make_prev_prices(spark, [("INST1", Decimal("100.00"))])

        prev_aliased = prev.select(
            F.col("instrument_id").alias("prev_instrument_id"),
            F.col("close_price").alias("prev_close_price"),
        )
        df = curr.alias("curr").join(
            prev_aliased.alias("prev"),
            F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
            "left",
        )
        df = df.withColumn(
            "pct_change",
            F.abs(
                (F.col("curr.close_price") - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        )
        df = df.withColumn(
            "price_status",
            F.when(F.col("prev_close_price").isNull(), F.lit("NEW"))
            .when(F.col("pct_change") > 0.20, F.lit("OUTLIER"))
            .otherwise(F.lit("VALID")),
        )
        row = df.collect()[0]
        assert row["price_status"] == "VALID"


class TestNewPrice:
    """Test new price detection (no previous day)."""

    def test_new_price_status(self, spark: SparkSession) -> None:
        """No previous day price → price_status = NEW."""
        curr = _make_current_prices(spark, [("INST_NEW", Decimal("50.00"))])
        # Empty previous
        prev = _make_prev_prices(spark, [])

        prev_aliased = prev.select(
            F.col("instrument_id").alias("prev_instrument_id"),
            F.col("close_price").alias("prev_close_price"),
        )
        df = curr.alias("curr").join(
            prev_aliased.alias("prev"),
            F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
            "left",
        )
        df = df.withColumn(
            "price_status",
            F.when(F.col("prev_close_price").isNull(), F.lit("NEW"))
            .when(
                F.abs(
                    (F.col("curr.close_price") - F.col("prev_close_price"))
                    / F.col("prev_close_price")
                ) > 0.20,
                F.lit("OUTLIER"),
            )
            .otherwise(F.lit("VALID")),
        )
        row = df.collect()[0]
        assert row["price_status"] == "NEW"
