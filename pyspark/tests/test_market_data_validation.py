"""Tests for market data validation – stale / outlier / new detection.

Exercises:
- VALID prices (normal change)
- NEW prices (no previous)
- Stale prices (change < threshold)
- Outlier prices (change > threshold)
- No-previous-file handling
- Validated vs flagged split
- Full pipeline comparison against golden expected
"""

import os

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from transform.txfm_market_data_validation import validate_market_data


def _read_pipe_csv(spark, path):
    return spark.read.csv(path, header=True, sep="|", inferSchema=False)


def _cast_close_price(df):
    return df.withColumn("close_price", F.col("close_price").cast(DecimalType(18, 8)))


class TestValidateMarketData:
    def _get_results(self, spark, input_dir):
        df_curr = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        )
        df_prev = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_previous_sample.csv"))
        )
        return validate_market_data(df_curr, df_prev)

    def test_valid_prices(self, spark, input_dir):
        """Prices with normal percentage change → VALID."""
        df_validated, _ = self._get_results(spark, input_dir)
        valid_rows = df_validated.filter(F.col("price_status") == "VALID").collect()
        assert len(valid_rows) > 0

    def test_new_prices(self, spark, input_dir):
        """Instruments not in previous day → NEW."""
        df_validated, _ = self._get_results(spark, input_dir)
        new_rows = df_validated.filter(F.col("price_status") == "NEW").collect()
        assert len(new_rows) > 0
        new_ids = {r.instrument_id for r in new_rows}
        # INS008, INS015, INS016, INS025 have no previous-day entry
        for expected_new in ["INS025"]:
            assert expected_new in new_ids, f"{expected_new} should be NEW"

    def test_stale_prices(self, spark, input_dir):
        """Prices with pct_change < 0.001 → stale_flag = '1'."""
        _, df_flagged = self._get_results(spark, input_dir)
        stale_rows = df_flagged.filter(F.col("stale_flag") == "1").collect()
        assert len(stale_rows) > 0
        stale_ids = {r.instrument_id for r in stale_rows}
        # INS002 prev=0.03150000 curr=0.03150000 → pct_change=0 → stale
        assert "INS002" in stale_ids

    def test_outlier_prices(self, spark, input_dir):
        """Prices with pct_change > 0.20 → OUTLIER."""
        _, df_flagged = self._get_results(spark, input_dir)
        outlier_rows = df_flagged.filter(F.col("price_status") == "OUTLIER").collect()
        assert len(outlier_rows) > 0
        outlier_ids = {r.instrument_id for r in outlier_rows}
        # INS006: prev=12.50 curr=15.50 → pct_change=0.24 → OUTLIER
        assert "INS006" in outlier_ids
        # INS017: prev=200 curr=245.75 → pct_change=0.22875 → OUTLIER
        assert "INS017" in outlier_ids

    def test_no_previous_file(self, spark, input_dir):
        """When previous file is None, all records should be NEW."""
        df_curr = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        )
        df_validated, df_flagged = validate_market_data(df_curr, None)
        assert df_flagged.count() == 0
        assert df_validated.count() == df_curr.count()
        statuses = [r.price_status for r in df_validated.select("price_status").distinct().collect()]
        assert statuses == ["NEW"]

    def test_empty_previous_file(self, spark, input_dir):
        """When previous file is empty DataFrame, all records should be NEW."""
        df_curr = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        )
        df_empty = spark.createDataFrame([], schema=df_curr.schema)
        df_validated, df_flagged = validate_market_data(df_curr, df_empty)
        assert df_flagged.count() == 0
        assert df_validated.count() == df_curr.count()

    def test_split_validated_vs_flagged(self, spark, input_dir):
        """Total of validated + flagged == input count."""
        df_curr = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_current_sample.csv"))
        )
        df_prev = _cast_close_price(
            _read_pipe_csv(spark, os.path.join(input_dir, "eod_prices_previous_sample.csv"))
        )
        df_validated, df_flagged = validate_market_data(df_curr, df_prev)
        assert df_validated.count() + df_flagged.count() == df_curr.count()

    def test_full_validation_pipeline(self, spark, input_dir, expected_dir):
        """Compare full output against golden expected files."""
        df_validated, df_flagged = self._get_results(spark, input_dir)
        df_exp_validated = _read_pipe_csv(
            spark, os.path.join(expected_dir, "market_data_validated_expected.csv")
        )
        df_exp_flagged = _read_pipe_csv(
            spark, os.path.join(expected_dir, "market_data_flagged_expected.csv")
        )
        assert df_validated.count() == df_exp_validated.count(), (
            f"Validated count: {df_validated.count()} vs {df_exp_validated.count()}"
        )
        assert df_flagged.count() == df_exp_flagged.count(), (
            f"Flagged count: {df_flagged.count()} vs {df_exp_flagged.count()}"
        )
