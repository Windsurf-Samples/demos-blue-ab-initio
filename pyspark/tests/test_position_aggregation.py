"""Tests for position aggregation transform.

Covers:
  - Position aggregation (sum of Greeks, count/countDistinct)
  - Asset class derivation for positions
"""

from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from transform.txfm_position_aggregation import (
    _derive_asset_class,
    aggregate_positions,
)


class TestPositionAggregation:
    """Test position rollup and aggregation."""

    def _make_enriched_positions(self, spark: SparkSession) -> DataFrame:
        """Create a small enriched positions DataFrame for aggregation."""
        schema = StructType([
            StructField("book_id", StringType()),
            StructField("desk_id", StringType()),
            StructField("entity_code", StringType()),
            StructField("asset_class", StringType()),
            StructField("business_date", DateType()),
            StructField("instrument_id", StringType()),
            StructField("market_value_gbp", DecimalType(25, 6)),
            StructField("unrealised_pnl_gbp", DecimalType(25, 6)),
            StructField("delta", DecimalType(25, 6)),
            StructField("gamma", DecimalType(25, 6)),
            StructField("vega", DecimalType(25, 6)),
        ])
        from datetime import date
        data = [
            ("BK01", "IR_DESK", "LNIR", "IR", date(2024, 1, 15),
             "INST_A", Decimal("1000000"), Decimal("50000"),
             Decimal("0.5"), Decimal("0.01"), Decimal("100")),
            ("BK01", "IR_DESK", "LNIR", "IR", date(2024, 1, 15),
             "INST_B", Decimal("2000000"), Decimal("-30000"),
             Decimal("0.3"), Decimal("0.02"), Decimal("200")),
            ("BK01", "IR_DESK", "LNIR", "IR", date(2024, 1, 15),
             "INST_A", Decimal("500000"), Decimal("10000"),
             Decimal("0.1"), Decimal("0.005"), Decimal("50")),
        ]
        return spark.createDataFrame(data, schema=schema)

    def test_sum_market_value(self, spark: SparkSession) -> None:
        """Total market_value_gbp should be sum of all positions."""
        df = self._make_enriched_positions(spark)
        result = aggregate_positions(df, "EOD_20240115")
        row = result.collect()[0]
        assert abs(float(row["total_market_value_gbp"]) - 3500000.0) < 0.01

    def test_sum_unrealised_pnl(self, spark: SparkSession) -> None:
        """Total unrealised_pnl_gbp should sum correctly (including negatives)."""
        df = self._make_enriched_positions(spark)
        result = aggregate_positions(df, "EOD_20240115")
        row = result.collect()[0]
        assert abs(float(row["total_unrealised_pnl_gbp"]) - 30000.0) < 0.01

    def test_sum_greeks(self, spark: SparkSession) -> None:
        """Greek aggregations should be correct sums."""
        df = self._make_enriched_positions(spark)
        result = aggregate_positions(df, "EOD_20240115")
        row = result.collect()[0]
        assert abs(float(row["total_delta"]) - 0.9) < 0.001
        assert abs(float(row["total_gamma"]) - 0.035) < 0.001
        assert abs(float(row["total_vega"]) - 350.0) < 0.01

    def test_count_positions(self, spark: SparkSession) -> None:
        """Position count should be 3 (total rows)."""
        df = self._make_enriched_positions(spark)
        result = aggregate_positions(df, "EOD_20240115")
        row = result.collect()[0]
        assert row["position_count"] == "3"

    def test_count_distinct_instruments(self, spark: SparkSession) -> None:
        """Distinct instrument count should be 2 (INST_A, INST_B)."""
        df = self._make_enriched_positions(spark)
        result = aggregate_positions(df, "EOD_20240115")
        row = result.collect()[0]
        assert row["instrument_count"] == "2"

    def test_asset_class_derivation(self, spark: SparkSession) -> None:
        """Test asset class derivation for positions."""
        df = spark.createDataFrame(
            [("IRS",), ("FX_SPOT",), ("EQUITY_SWAP",), ("CDS",), ("COMMODITY_FWD",), ("EXOTIC",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert results == ["IR", "FX", "EQ", "CR", "CO", "OTHER"]
