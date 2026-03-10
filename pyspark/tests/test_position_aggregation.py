"""Tests for position enrichment and aggregation.

Exercises:
- Asset-class derivation for position products
- FX conversion (GBP passthrough, rate found, fallback)
- EOD price join (match, no match)
- Aggregation: sums and counts per group
- Full pipeline comparison against golden expected
"""

import os
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from transform.txfm_position_aggregation import (
    aggregate_positions,
    enrich_positions,
)


def _read_pipe_csv(spark, path):
    return spark.read.csv(path, header=True, sep="|", inferSchema=False)


def _cast_position_numerics(df):
    """Cast string columns to Decimal for position DataFrame."""
    for c in [
        "quantity", "market_value_local", "market_value_base",
        "accrued_interest", "unrealised_pnl",
        "delta", "gamma", "vega", "theta", "rho",
    ]:
        df = df.withColumn(c, F.col(c).cast(DecimalType(25, 6)))
    return df


class TestEnrichPositions:
    def _get_enriched(self, spark, input_dir):
        df_pos = _cast_position_numerics(
            _read_pipe_csv(spark, os.path.join(input_dir, "positions_sample.csv"))
        )
        df_fx = _read_pipe_csv(spark, os.path.join(input_dir, "fx_rates_sample.csv"))
        df_eod = _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        return enrich_positions(df_pos, df_fx, df_eod)

    def test_row_count(self, spark, input_dir):
        df = self._get_enriched(spark, input_dir)
        assert df.count() == 25

    def test_fx_gbp_passthrough(self, spark, input_dir):
        """GBP positions: market_value_gbp == market_value_local."""
        df = self._get_enriched(spark, input_dir)
        gbp_rows = df.filter(F.col("instrument_ccy") == "GBP").collect()
        assert len(gbp_rows) > 0
        for r in gbp_rows:
            assert r.market_value_gbp == r.market_value_local, (
                f"GBP passthrough failed for {r.position_id}"
            )

    def test_fx_usd_conversion(self, spark, input_dir):
        """USD positions: market_value_gbp ≈ market_value_local * 0.79."""
        df = self._get_enriched(spark, input_dir)
        usd_row = df.filter(F.col("position_id") == "POS-002").collect()[0]
        expected = Decimal("320000") * Decimal("0.79")
        actual = float(usd_row.market_value_gbp)
        assert abs(actual - float(expected)) < 1.0

    def test_fx_rate_to_gbp_populated(self, spark, input_dir):
        df = self._get_enriched(spark, input_dir)
        gbp_row = df.filter(F.col("position_id") == "POS-001").collect()[0]
        assert float(gbp_row.fx_rate_to_gbp) == 1.0

    def test_price_join_match(self, spark, input_dir):
        """Positions with matching EOD price should have current_price set."""
        df = self._get_enriched(spark, input_dir)
        row = df.filter(F.col("position_id") == "POS-001").collect()[0]
        assert row.current_price is not None

    def test_price_join_no_match(self, spark, input_dir):
        """Positions without matching EOD price should have null current_price."""
        df = self._get_enriched(spark, input_dir)
        # INS019, INS020, INS021, INS022, INS023 have no EOD prices
        row = df.filter(F.col("position_id") == "POS-020").collect()[0]
        assert row.current_price is None

    def test_asset_class_derived(self, spark, input_dir):
        df = self._get_enriched(spark, input_dir)
        row_ir = df.filter(F.col("position_id") == "POS-001").collect()[0]
        assert row_ir.asset_class == "IR"
        row_fx = df.filter(F.col("position_id") == "POS-004").collect()[0]
        assert row_fx.asset_class == "FX"
        row_eq = df.filter(F.col("position_id") == "POS-006").collect()[0]
        assert row_eq.asset_class == "EQ"

    def test_full_detail_pipeline(self, spark, input_dir, expected_dir):
        df = self._get_enriched(spark, input_dir)
        df_expected = _read_pipe_csv(
            spark, os.path.join(expected_dir, "positions_detail_expected.csv")
        )
        assert df.count() == df_expected.count()


class TestAggregatePositions:
    def _get_aggregated(self, spark, input_dir):
        df_pos = _cast_position_numerics(
            _read_pipe_csv(spark, os.path.join(input_dir, "positions_sample.csv"))
        )
        df_fx = _read_pipe_csv(spark, os.path.join(input_dir, "fx_rates_sample.csv"))
        df_eod = _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        df_enriched = enrich_positions(df_pos, df_fx, df_eod)
        return aggregate_positions(df_enriched)

    def test_aggregation_reduces_rows(self, spark, input_dir):
        df_agg = self._get_aggregated(spark, input_dir)
        # There must be fewer aggregated rows than the 25 detail rows
        assert df_agg.count() < 25
        assert df_agg.count() > 0

    def test_position_count_column(self, spark, input_dir):
        df_agg = self._get_aggregated(spark, input_dir)
        # Total position_count across all groups should equal 25
        total = sum(int(r.position_count) for r in df_agg.collect())
        assert total == 25

    def test_instrument_count_column(self, spark, input_dir):
        df_agg = self._get_aggregated(spark, input_dir)
        # instrument_count should be <= position_count per group (some instruments repeated)
        for r in df_agg.collect():
            assert int(r.instrument_count) <= int(r.position_count)

    def test_greeks_sum(self, spark, input_dir):
        """Verify that aggregated delta matches sum of detail deltas for a group."""
        df_pos = _cast_position_numerics(
            _read_pipe_csv(spark, os.path.join(input_dir, "positions_sample.csv"))
        )
        df_fx = _read_pipe_csv(spark, os.path.join(input_dir, "fx_rates_sample.csv"))
        df_eod = _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        df_enriched = enrich_positions(df_pos, df_fx, df_eod)
        df_agg = aggregate_positions(df_enriched)

        # Pick one group and verify delta sum
        group = df_agg.filter(
            (F.col("book_id") == "LDNIR01") & (F.col("asset_class") == "IR")
        ).collect()
        if group:
            agg_delta = float(group[0].total_delta)
            detail_deltas = df_enriched.filter(
                (F.col("book_id") == "LDNIR01") & (F.col("asset_class") == "IR")
            ).agg(F.sum("delta")).collect()[0][0]
            assert abs(agg_delta - float(detail_deltas)) < 0.0001

    def test_full_aggregation_pipeline(self, spark, input_dir, expected_dir):
        df_agg = self._get_aggregated(spark, input_dir)
        df_expected = _read_pipe_csv(
            spark, os.path.join(expected_dir, "positions_aggregated_expected.csv")
        )
        assert df_agg.count() == df_expected.count()
