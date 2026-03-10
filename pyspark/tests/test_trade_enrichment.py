"""Tests for trade enrichment transform.

Covers:
  - Trade normalisation for each source (Calypso/Murex/Summit field mappings)
  - Asset class derivation logic (IR/FX/EQ/CR/CO/OTHER)
  - FX conversion (GBP passthrough, rate multiplication, missing rate fallback)
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from transform.txfm_trade_enrichment import (
    _derive_asset_class,
    enrich_with_fx,
    normalise_calypso,
    normalise_murex,
    normalise_summit,
)


# ── Asset class derivation ──────────────────────────────────────────────────

class TestAssetClassDerivation:
    """Test asset class derivation from product_type."""

    def test_interest_rate_products(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [("IRS",), ("FRA",), ("SWAPTION",), ("CAP_FLOOR",), ("INTEREST_RATE",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert all(ac == "IR" for ac in results)

    def test_fx_products(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [("FX_SPOT",), ("NDF",), ("CURRENCY_SWAP",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert all(ac == "FX" for ac in results)

    def test_equity_products(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [("EQUITY_SWAP",), ("CFD",), ("ETF",), ("STOCK_OPTION",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert all(ac == "EQ" for ac in results)

    def test_credit_products(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [("CDS",), ("CDO",), ("CLN",), ("CREDIT_DEFAULT",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert all(ac == "CR" for ac in results)

    def test_commodity_products(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [("COMMODITY_SWAP",), ("COMMOD_FWD",)],
            ["product_type"],
        )
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        results = [r["asset_class"] for r in df.collect()]
        assert all(ac == "CO" for ac in results)

    def test_unknown_product_type(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("EXOTIC_UNKNOWN",)], ["product_type"])
        df = df.withColumn("asset_class", _derive_asset_class("product_type"))
        result = df.collect()[0]["asset_class"]
        assert result == "OTHER"


# ── Trade normalisation ─────────────────────────────────────────────────────

class TestCalypsoNormalisation:
    """Test Calypso trade normalisation."""

    def test_field_mapping_and_entity_code(self, spark: SparkSession) -> None:
        """Test that Calypso fields map correctly and entity_code = book_id[1:4]."""
        from schemas.trade_schemas import trade_calypso_raw_t

        row = Row(
            feed_id="F001", feed_timestamp="2024-01-15 10:00:00",
            trade_ref="TR001", trade_version="1",
            trade_status="ACTIVE", trade_type="SPOT",
            product_type="FX_SPOT", product_subtype="G10",
            book_id="LNFX001", desk_id="FX_DESK",
            trader_id="TRD01", counterparty_id="CP001",
            counterparty_name="Test Bank",
            trade_date="2024-01-15", settlement_date="2024-01-17",
            maturity_date="2024-01-17",
            notional_amount="1000000.00", notional_ccy="USD",
            settlement_amount="800000.00", settlement_ccy="GBP",
            trade_price="0.80", market_value="1000.00",
            market_value_ccy="USD",
            underlying_asset="USDGBP", strike_price=None,
            option_type=None, buy_sell_ind="BUY",
            long_short_ind="LONG", raw_payload=None,
        )
        df = spark.createDataFrame([row], schema=trade_calypso_raw_t)

        result = normalise_calypso(df, "2024-01-15", "EOD_20240115")
        row_out = result.collect()[0]

        assert row_out["trade_id"] == "CAL_TR001"
        assert row_out["source_system"] == "CALYPSO"
        assert row_out["entity_code"] == "LNFX"
        assert row_out["asset_class"] == "FX"
        assert row_out["batch_id"] == "EOD_20240115"


class TestMurexNormalisation:
    """Test Murex trade normalisation."""

    def test_mx_prefix_field_mapping(self, spark: SparkSession) -> None:
        from schemas.trade_schemas import trade_murex_raw_t

        row = Row(
            feed_id="F002", feed_timestamp="2024-01-15 10:00:00",
            mx_trade_id="MX123", mx_version="1",
            mx_status="LIVE", mx_trade_type="IRS",
            mx_product_family="IR", mx_product_type="IRS",
            mx_portfolio="PT01", mx_book="LNIR001",
            mx_desk="IR_DESK", mx_trader="TRD02",
            mx_cpty_code="CP002", mx_cpty_long_name="Another Bank",
            mx_trade_date="2024-01-15", mx_value_date="2024-01-17",
            mx_maturity_date="2025-01-15",
            mx_nominal="5000000.00", mx_nominal_ccy="EUR",
            mx_settle_amount="0.00", mx_settle_ccy="EUR",
            mx_price="1.25", mx_mkt_value="50000.00",
            mx_mkt_value_ccy="EUR",
            mx_underlying="EURIBOR3M", mx_strike=None,
            mx_buy_sell="BUY", raw_payload=None,
        )
        df = spark.createDataFrame([row], schema=trade_murex_raw_t)

        result = normalise_murex(df, "2024-01-15", "EOD_20240115")
        row_out = result.collect()[0]

        assert row_out["trade_id"] == "MX_MX123"
        assert row_out["source_system"] == "MUREX"
        assert row_out["entity_code"] == "LNIR"
        assert row_out["asset_class"] == "IR"


class TestSummitNormalisation:
    """Test Summit trade normalisation."""

    def test_smt_prefix_field_mapping(self, spark: SparkSession) -> None:
        from schemas.trade_schemas import trade_summit_raw_t

        row = Row(
            feed_id="F003", feed_timestamp="2024-01-15 10:00:00",
            smt_deal_no="SMT456", smt_version_no="1",
            smt_deal_status="ACTIVE", smt_deal_type="BOND",
            smt_product_class="BOND", smt_product_group="CREDIT",
            smt_folder="FLD01", smt_book="LNCR001",
            smt_desk="CR_DESK", smt_entity="LNCR",
            smt_cpty_id="CP003", smt_cpty_name="Third Bank",
            smt_trade_date="2024-01-15", smt_settle_date="2024-01-18",
            smt_maturity_date="2029-01-15",
            smt_notional="2000000.00", smt_notional_ccy="GBP",
            smt_principal="2050000.00", smt_principal_ccy="GBP",
            smt_rate="3.50", smt_mkt_value="2100000.00",
            smt_mkt_value_ccy="GBP",
            smt_underlying_id="GILT5Y", smt_strike_rate=None,
            smt_direction="BUY", raw_payload=None,
        )
        df = spark.createDataFrame([row], schema=trade_summit_raw_t)

        result = normalise_summit(df, "2024-01-15", "EOD_20240115")
        row_out = result.collect()[0]

        assert row_out["trade_id"] == "SMT_SMT456"
        assert row_out["source_system"] == "SUMMIT"
        assert row_out["entity_code"] == "LNCR"
        assert row_out["asset_class"] == "CR"


# ── FX conversion ───────────────────────────────────────────────────────────

class TestFXConversion:
    """Test FX rate application for GBP conversion."""

    def _make_trade_df(self, spark: SparkSession) -> DataFrame:
        """Create a small normalised trades DataFrame."""
        schema = StructType([
            StructField("trade_id", StringType()),
            StructField("notional_amount", DecimalType(25, 6)),
            StructField("notional_ccy", StringType()),
            StructField("notional_amount_gbp", DecimalType(25, 6)),
            StructField("market_value", DecimalType(25, 6)),
            StructField("market_value_ccy", StringType()),
            StructField("market_value_gbp", DecimalType(25, 6)),
        ])
        data = [
            ("T1", Decimal("1000000"), "GBP", None, Decimal("50000"), "GBP", None),
            ("T2", Decimal("1000000"), "USD", None, Decimal("50000"), "USD", None),
            ("T3", Decimal("1000000"), "JPY", None, Decimal("50000"), "JPY", None),
        ]
        return spark.createDataFrame(data, schema=schema)

    def _make_fx_df(self, spark: SparkSession) -> DataFrame:
        """Create FX rates DataFrame."""
        schema = StructType([
            StructField("base_ccy", StringType()),
            StructField("quote_ccy", StringType()),
            StructField("spot_rate", DecimalType(18, 8)),
        ])
        data = [
            ("USD", "GBP", Decimal("0.79")),
            ("EUR", "GBP", Decimal("0.86")),
        ]
        return spark.createDataFrame(data, schema=schema)

    def test_gbp_passthrough(self, spark: SparkSession) -> None:
        """GBP amounts should pass through unchanged."""
        df_trades = self._make_trade_df(spark)
        df_fx = self._make_fx_df(spark)
        result = enrich_with_fx(df_trades, df_fx)

        gbp_row = result.filter(F.col("trade_id") == "T1").collect()[0]
        assert float(gbp_row["notional_amount_gbp"]) == 1000000.0
        assert float(gbp_row["market_value_gbp"]) == 50000.0

    def test_fx_rate_multiplication(self, spark: SparkSession) -> None:
        """USD amounts should be multiplied by 0.79 rate."""
        df_trades = self._make_trade_df(spark)
        df_fx = self._make_fx_df(spark)
        result = enrich_with_fx(df_trades, df_fx)

        usd_row = result.filter(F.col("trade_id") == "T2").collect()[0]
        assert abs(float(usd_row["notional_amount_gbp"]) - 790000.0) < 0.01

    def test_missing_rate_fallback(self, spark: SparkSession) -> None:
        """JPY (no rate) should fall back to original amount."""
        df_trades = self._make_trade_df(spark)
        df_fx = self._make_fx_df(spark)
        result = enrich_with_fx(df_trades, df_fx)

        jpy_row = result.filter(F.col("trade_id") == "T3").collect()[0]
        assert float(jpy_row["notional_amount_gbp"]) == 1000000.0
