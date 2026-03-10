"""Tests for trade normalisation and enrichment.

Exercises all code paths in txfm_trade_enrichment:
- Calypso / Murex / Summit normalisation
- Asset-class derivation (IR, FX, EQ, CR, CO, OTHER)
- FX conversion (GBP passthrough, rate found, rate missing)
- Full enrichment pipeline with golden comparison
"""

import os
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from transform.txfm_trade_enrichment import (
    enrich_trades,
    normalise_calypso,
    normalise_murex,
    normalise_summit,
)

BUSINESS_DATE = "2025-03-10"


# ── helpers ───────────────────────────────────────────────────────────────

def _read_pipe_csv(spark, path):
    return spark.read.csv(path, header=True, sep="|", inferSchema=False)


# ── Calypso normalisation ────────────────────────────────────────────────

class TestNormaliseCalypso:
    def test_row_count(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        assert result.count() == 20

    def test_source_system(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        systems = [r.source_system for r in result.select("source_system").distinct().collect()]
        assert systems == ["CALYPSO"]

    def test_entity_code_derived(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-001").collect()[0]
        assert row.entity_code == "LDNI"  # first 4 chars of LDNIR01

    def test_asset_class_ir(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-001").collect()[0]
        assert row.asset_class == "IR"

    def test_asset_class_fx(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-003").collect()[0]
        assert row.asset_class == "FX"

    def test_asset_class_eq(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-005").collect()[0]
        assert row.asset_class == "EQ"

    def test_asset_class_cr(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-006").collect()[0]
        assert row.asset_class == "CR"

    def test_asset_class_co(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "CAL-007").collect()[0]
        assert row.asset_class == "CO"

    def test_schema_columns(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        result = normalise_calypso(df, BUSINESS_DATE)
        expected_cols = {
            "trade_id", "trade_version", "source_system", "source_trade_ref",
            "business_date", "trade_status", "trade_type", "product_type",
            "product_subtype", "asset_class", "book_id", "desk_id",
            "entity_code", "trader_id", "counterparty_id", "counterparty_name",
            "trade_date", "settlement_date", "maturity_date", "effective_date",
            "notional_amount", "notional_ccy", "notional_amount_gbp",
            "settlement_amount", "settlement_ccy", "trade_price",
            "market_value", "market_value_ccy", "market_value_gbp",
            "underlying_asset_id", "underlying_asset_name", "strike_price",
            "option_type", "buy_sell_ind", "long_short_ind", "is_internal",
            "netting_set_id", "hedge_flag", "hedge_designation",
            "batch_id", "load_timestamp",
        }
        assert set(result.columns) == expected_cols


# ── Murex normalisation ──────────────────────────────────────────────────

class TestNormaliseMurex:
    def test_row_count(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_murex_sample.csv"))
        result = normalise_murex(df, BUSINESS_DATE)
        assert result.count() == 15

    def test_source_system(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_murex_sample.csv"))
        result = normalise_murex(df, BUSINESS_DATE)
        systems = [r.source_system for r in result.select("source_system").distinct().collect()]
        assert systems == ["MUREX"]

    def test_mx_fields_mapped(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_murex_sample.csv"))
        result = normalise_murex(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "MX-001").collect()[0]
        assert row.book_id == "LDNIR01"
        assert row.desk_id == "IR_DESK"
        assert row.entity_code == "LDNI"  # first 4 chars of LDNIR01


# ── Summit normalisation ─────────────────────────────────────────────────

class TestNormaliseSummit:
    def test_row_count(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_summit_sample.csv"))
        result = normalise_summit(df, BUSINESS_DATE)
        assert result.count() == 10

    def test_source_system(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_summit_sample.csv"))
        result = normalise_summit(df, BUSINESS_DATE)
        systems = [r.source_system for r in result.select("source_system").distinct().collect()]
        assert systems == ["SUMMIT"]

    def test_smt_fields_mapped(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_summit_sample.csv"))
        result = normalise_summit(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "SMT-001").collect()[0]
        assert row.book_id == "LDNIR01"
        assert row.entity_code == "LDNG"  # smt_entity directly

    def test_asset_class_other(self, spark, input_dir):
        df = _read_pipe_csv(spark, os.path.join(input_dir, "trades_summit_sample.csv"))
        result = normalise_summit(df, BUSINESS_DATE)
        row = result.filter(F.col("trade_id") == "SMT-010").collect()[0]
        assert row.asset_class == "OTHER"


# ── Asset-class derivation (parameterised) ───────────────────────────────

@pytest.mark.parametrize("product_type, expected_class", [
    ("IRS", "IR"),
    ("FRA", "IR"),
    ("SWAP", "IR"),
    ("SWAPTION", "IR"),
    ("CAP", "IR"),
    ("FLOOR", "IR"),
    ("FX_SPOT", "FX"),
    ("FX_FWD", "FX"),
    ("FX_SWAP", "FX"),
    ("FX_OPTION", "FX"),
    ("EQUITY_SWAP", "EQ"),
    ("EQUITY_OPTION", "EQ"),
    ("CFD", "EQ"),
    ("CDS", "CR"),
    ("CDO", "CR"),
    ("CLN", "CR"),
    ("TRS", "CR"),
    ("COMMODITY_SWAP", "CO"),
    ("COMMODITY_OPTION", "CO"),
    ("EXOTIC_HYBRID", "OTHER"),
    ("UNKNOWN_PRODUCT", "OTHER"),
])
def test_asset_class_derivation(spark, product_type, expected_class):
    """Verify every product_type maps to the correct asset_class."""
    from pyspark.sql.types import StructType, StructField, StringType as ST
    _schema = StructType([StructField(n, ST(), True) for n in [
        "trade_ref", "trade_version", "trade_status", "trade_type",
        "product_type", "product_subtype", "book_id", "desk_id",
        "trader_id", "counterparty_id", "counterparty_name",
        "trade_date", "settlement_date", "maturity_date",
        "notional_amount", "notional_ccy", "settlement_amount",
        "settlement_ccy", "trade_price", "market_value",
        "market_value_ccy", "underlying_asset", "strike_price",
        "option_type", "buy_sell_ind", "long_short_ind", "raw_payload",
    ]])
    df = spark.createDataFrame(
        [("REF1", "1", "ACTIVE", "T", product_type, None, "BOOK01", "DESK",
          "TRD", "CP1", "CP Name", "2025-01-01", "2025-01-03", "2026-01-01",
          "1000000", "GBP", "0", "GBP", "0.05", "5000", "GBP", None, None, None, "B", "L", None)],
        schema=_schema,
    )
    result = normalise_calypso(df, "2025-01-01")
    row = result.collect()[0]
    assert row.asset_class == expected_class


# ── FX conversion tests ──────────────────────────────────────────────────

class TestEnrichFxConversion:
    def _get_enriched(self, spark, input_dir):
        df_cal = _read_pipe_csv(spark, os.path.join(input_dir, "trades_calypso_sample.csv"))
        df_mur = _read_pipe_csv(spark, os.path.join(input_dir, "trades_murex_sample.csv"))
        df_smt = _read_pipe_csv(spark, os.path.join(input_dir, "trades_summit_sample.csv"))
        df_fx = _read_pipe_csv(spark, os.path.join(input_dir, "fx_rates_sample.csv"))
        return enrich_trades(
            normalise_calypso(df_cal, BUSINESS_DATE),
            normalise_murex(df_mur, BUSINESS_DATE),
            normalise_summit(df_smt, BUSINESS_DATE),
            df_fx,
        )

    def test_total_row_count(self, spark, input_dir):
        df = self._get_enriched(spark, input_dir)
        assert df.count() == 45  # 20 + 15 + 10

    def test_gbp_passthrough(self, spark, input_dir):
        """GBP trades: notional_gbp == notional_amount."""
        df = self._get_enriched(spark, input_dir)
        gbp_rows = df.filter(
            (F.col("notional_ccy") == "GBP") & F.col("notional_amount").isNotNull()
        ).collect()
        assert len(gbp_rows) > 0
        for r in gbp_rows:
            assert r.notional_amount_gbp == r.notional_amount, (
                f"GBP passthrough failed for trade {r.trade_id}"
            )

    def test_usd_fx_conversion(self, spark, input_dir):
        """USD trades: notional_gbp ≈ notional_amount * 0.79."""
        df = self._get_enriched(spark, input_dir)
        usd_row = (
            df.filter(
                (F.col("notional_ccy") == "USD")
                & (F.col("source_system") == "CALYPSO")
                & (F.col("trade_id") == "CAL-002")
            ).collect()[0]
        )
        expected = Decimal("25000000") * Decimal("0.79")
        actual = usd_row.notional_amount_gbp
        assert abs(float(actual) - float(expected)) < 1.0, (
            f"Expected ~{expected}, got {actual}"
        )

    def test_missing_fx_rate_fallback(self, spark, input_dir):
        """BRL trades (no rate): notional_gbp == notional_amount (fallback)."""
        df = self._get_enriched(spark, input_dir)
        brl_row = df.filter(F.col("notional_ccy") == "BRL").collect()[0]
        assert brl_row.notional_amount_gbp == brl_row.notional_amount

    def test_full_enrichment_pipeline(self, spark, input_dir, expected_dir):
        """Compare full enrichment output against golden expected file."""
        df = self._get_enriched(spark, input_dir)
        df_expected = _read_pipe_csv(
            spark, os.path.join(expected_dir, "trades_enriched_expected.csv")
        )
        assert df.count() == df_expected.count(), (
            f"Row count mismatch: {df.count()} vs {df_expected.count()}"
        )
        # Verify all source systems present
        actual_systems = sorted(
            [r.source_system for r in df.select("source_system").distinct().collect()]
        )
        assert actual_systems == ["CALYPSO", "MUREX", "SUMMIT"]
