"""Trade normalisation and enrichment.

Migrated from: mp/transform/txfm_trade_enrichment.mp

Takes raw extracts from Calypso, Murex and Summit, maps them to the
canonical ``trade_record_t`` schema, and enriches with FX conversion to GBP.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


# ── Asset-class derivation (shared across all three normalisers) ──────────

# Mapping from product_type tokens to asset_class codes.
# Matches lines 105-116 / 49-63 of the Ab Initio graphs.
_IR_PRODUCTS = ["IRS", "FRA", "SWAP", "SWAPTION", "CAP", "FLOOR"]
_FX_PRODUCTS = ["FX_SPOT", "FX_FWD", "FX_SWAP", "FX_OPTION"]
_EQ_PRODUCTS = ["EQUITY_SWAP", "EQUITY_OPTION", "CFD"]
_CR_PRODUCTS = ["CDS", "CDO", "CLN", "TRS"]
_CO_PRODUCTS = ["COMMODITY_SWAP", "COMMODITY_OPTION"]


def _derive_asset_class(product_type_col: str = "product_type") -> F.Column:
    """Return a Column expression that derives ``asset_class`` from *product_type_col*."""
    return (
        F.when(F.col(product_type_col).isin(_IR_PRODUCTS), F.lit("IR"))
        .when(F.col(product_type_col).isin(_FX_PRODUCTS), F.lit("FX"))
        .when(F.col(product_type_col).isin(_EQ_PRODUCTS), F.lit("EQ"))
        .when(F.col(product_type_col).isin(_CR_PRODUCTS), F.lit("CR"))
        .when(F.col(product_type_col).isin(_CO_PRODUCTS), F.lit("CO"))
        .otherwise(F.lit("OTHER"))
    )


# ── Normalise Calypso ─────────────────────────────────────────────────────

def normalise_calypso(df_calypso_raw: DataFrame, business_date: str) -> DataFrame:
    """Map Calypso-specific fields to the canonical ``trade_record_t``.

    Reference: txfm_trade_enrichment.mp lines 71-120.
    """
    return (
        df_calypso_raw
        .select(
            F.col("trade_ref").alias("trade_id"),
            F.col("trade_version"),
            F.lit("CALYPSO").alias("source_system"),
            F.col("trade_ref").alias("source_trade_ref"),
            F.lit(business_date).alias("business_date"),
            F.col("trade_status"),
            F.col("trade_type"),
            F.col("product_type"),
            F.col("product_subtype"),
            _derive_asset_class("product_type").alias("asset_class"),
            F.col("book_id"),
            F.col("desk_id"),
            F.substring(F.col("book_id"), 1, 4).alias("entity_code"),
            F.col("trader_id"),
            F.col("counterparty_id"),
            F.col("counterparty_name"),
            F.col("trade_date"),
            F.col("settlement_date"),
            F.col("maturity_date"),
            F.lit(None).cast("string").alias("effective_date"),
            F.col("notional_amount").cast(DecimalType(25, 6)).alias("notional_amount"),
            F.col("notional_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("notional_amount_gbp"),
            F.col("settlement_amount").cast(DecimalType(25, 6)).alias("settlement_amount"),
            F.col("settlement_ccy"),
            F.col("trade_price").cast(DecimalType(18, 8)).alias("trade_price"),
            F.col("market_value").cast(DecimalType(25, 6)).alias("market_value"),
            F.col("market_value_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("market_value_gbp"),
            F.col("underlying_asset").alias("underlying_asset_id"),
            F.lit(None).cast("string").alias("underlying_asset_name"),
            F.col("strike_price").cast(DecimalType(18, 8)).alias("strike_price"),
            F.col("option_type"),
            F.col("buy_sell_ind"),
            F.col("long_short_ind"),
            F.lit(None).cast("string").alias("is_internal"),
            F.lit(None).cast("string").alias("netting_set_id"),
            F.lit(None).cast("string").alias("hedge_flag"),
            F.lit(None).cast("string").alias("hedge_designation"),
            F.lit(None).cast("string").alias("batch_id"),
            F.lit(None).cast("string").alias("load_timestamp"),
        )
    )


# ── Normalise Murex ───────────────────────────────────────────────────────

def normalise_murex(df_murex_raw: DataFrame, business_date: str) -> DataFrame:
    """Map Murex ``mx_*`` fields to the canonical ``trade_record_t``.

    Reference: txfm_trade_enrichment.mp lines 127-158.
    """
    return (
        df_murex_raw
        .select(
            F.col("mx_trade_id").alias("trade_id"),
            F.col("mx_version").alias("trade_version"),
            F.lit("MUREX").alias("source_system"),
            F.col("mx_trade_id").alias("source_trade_ref"),
            F.lit(business_date).alias("business_date"),
            F.col("mx_status").alias("trade_status"),
            F.col("mx_trade_type").alias("trade_type"),
            F.col("mx_product_type").alias("product_type"),
            F.col("mx_product_family").alias("product_subtype"),
            _derive_asset_class("mx_product_type").alias("asset_class"),
            F.col("mx_book").alias("book_id"),
            F.col("mx_desk").alias("desk_id"),
            F.substring(F.col("mx_book"), 1, 4).alias("entity_code"),
            F.col("mx_trader").alias("trader_id"),
            F.col("mx_cpty_code").alias("counterparty_id"),
            F.col("mx_cpty_long_name").alias("counterparty_name"),
            F.col("mx_trade_date").alias("trade_date"),
            F.col("mx_value_date").alias("settlement_date"),
            F.col("mx_maturity_date").alias("maturity_date"),
            F.lit(None).cast("string").alias("effective_date"),
            F.col("mx_nominal").cast(DecimalType(25, 6)).alias("notional_amount"),
            F.col("mx_nominal_ccy").alias("notional_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("notional_amount_gbp"),
            F.col("mx_settle_amount").cast(DecimalType(25, 6)).alias("settlement_amount"),
            F.col("mx_settle_ccy").alias("settlement_ccy"),
            F.col("mx_price").cast(DecimalType(18, 8)).alias("trade_price"),
            F.col("mx_mkt_value").cast(DecimalType(25, 6)).alias("market_value"),
            F.col("mx_mkt_value_ccy").alias("market_value_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("market_value_gbp"),
            F.col("mx_underlying").alias("underlying_asset_id"),
            F.lit(None).cast("string").alias("underlying_asset_name"),
            F.col("mx_strike").cast(DecimalType(18, 8)).alias("strike_price"),
            F.lit(None).cast("string").alias("option_type"),
            F.col("mx_buy_sell").alias("buy_sell_ind"),
            F.lit(None).cast("string").alias("long_short_ind"),
            F.lit(None).cast("string").alias("is_internal"),
            F.lit(None).cast("string").alias("netting_set_id"),
            F.lit(None).cast("string").alias("hedge_flag"),
            F.lit(None).cast("string").alias("hedge_designation"),
            F.lit(None).cast("string").alias("batch_id"),
            F.lit(None).cast("string").alias("load_timestamp"),
        )
    )


# ── Normalise Summit ──────────────────────────────────────────────────────

def normalise_summit(df_summit_raw: DataFrame, business_date: str) -> DataFrame:
    """Map Summit ``smt_*`` fields to the canonical ``trade_record_t``.

    Reference: txfm_trade_enrichment.mp lines 165-195.
    """
    return (
        df_summit_raw
        .select(
            F.col("smt_deal_no").alias("trade_id"),
            F.col("smt_version_no").alias("trade_version"),
            F.lit("SUMMIT").alias("source_system"),
            F.col("smt_deal_no").alias("source_trade_ref"),
            F.lit(business_date).alias("business_date"),
            F.col("smt_deal_status").alias("trade_status"),
            F.col("smt_deal_type").alias("trade_type"),
            F.col("smt_product_group").alias("product_type"),
            F.col("smt_product_class").alias("product_subtype"),
            _derive_asset_class("smt_product_group").alias("asset_class"),
            F.col("smt_book").alias("book_id"),
            F.col("smt_desk").alias("desk_id"),
            F.col("smt_entity").alias("entity_code"),
            F.lit(None).cast("string").alias("trader_id"),
            F.col("smt_cpty_id").alias("counterparty_id"),
            F.col("smt_cpty_name").alias("counterparty_name"),
            F.col("smt_trade_date").alias("trade_date"),
            F.col("smt_settle_date").alias("settlement_date"),
            F.col("smt_maturity_date").alias("maturity_date"),
            F.lit(None).cast("string").alias("effective_date"),
            F.col("smt_notional").cast(DecimalType(25, 6)).alias("notional_amount"),
            F.col("smt_notional_ccy").alias("notional_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("notional_amount_gbp"),
            F.col("smt_principal").cast(DecimalType(25, 6)).alias("settlement_amount"),
            F.col("smt_principal_ccy").alias("settlement_ccy"),
            F.col("smt_rate").cast(DecimalType(18, 8)).alias("trade_price"),
            F.col("smt_mkt_value").cast(DecimalType(25, 6)).alias("market_value"),
            F.col("smt_mkt_value_ccy").alias("market_value_ccy"),
            F.lit(None).cast(DecimalType(25, 6)).alias("market_value_gbp"),
            F.col("smt_underlying_id").alias("underlying_asset_id"),
            F.lit(None).cast("string").alias("underlying_asset_name"),
            F.col("smt_strike_rate").cast(DecimalType(18, 8)).alias("strike_price"),
            F.lit(None).cast("string").alias("option_type"),
            F.col("smt_direction").alias("buy_sell_ind"),
            F.lit(None).cast("string").alias("long_short_ind"),
            F.lit(None).cast("string").alias("is_internal"),
            F.lit(None).cast("string").alias("netting_set_id"),
            F.lit(None).cast("string").alias("hedge_flag"),
            F.lit(None).cast("string").alias("hedge_designation"),
            F.lit(None).cast("string").alias("batch_id"),
            F.lit(None).cast("string").alias("load_timestamp"),
        )
    )


# ── Enrich trades ─────────────────────────────────────────────────────────

def enrich_trades(
    df_calypso_norm: DataFrame,
    df_murex_norm: DataFrame,
    df_summit_norm: DataFrame,
    df_fx_rates: DataFrame,
) -> DataFrame:
    """Union the three normalised DataFrames and apply FX conversion to GBP.

    Reference: txfm_trade_enrichment.mp lines 200-228.

    FX logic (lines 214-226):
    * If ``notional_ccy == "GBP"`` → ``notional_gbp = notional_amount``
    * Else if a matching ``spot_rate`` exists → multiply by ``spot_rate``
    * Else (no FX rate found) → fallback to ``notional_amount`` unchanged
    """
    # Union all three normalised sources
    df_all = (
        df_calypso_norm
        .unionByName(df_murex_norm, allowMissingColumns=True)
        .unionByName(df_summit_norm, allowMissingColumns=True)
    )

    # Prepare FX rates for join: base_ccy → spot_rate
    df_fx = df_fx_rates.select(
        F.col("base_ccy"),
        F.col("spot_rate").cast(DecimalType(18, 8)),
    ).dropDuplicates(["base_ccy"])

    # Left join on notional_ccy == base_ccy
    df_joined = df_all.join(
        df_fx,
        df_all["notional_ccy"] == df_fx["base_ccy"],
        "left",
    )

    # Apply GBP conversion
    df_enriched = df_joined.withColumn(
        "notional_amount_gbp",
        F.when(F.col("notional_ccy") == "GBP", F.col("notional_amount"))
        .when(F.col("spot_rate").isNotNull(), F.col("notional_amount") * F.col("spot_rate"))
        .otherwise(F.col("notional_amount")),
    ).withColumn(
        "market_value_gbp",
        F.when(F.col("notional_ccy") == "GBP", F.col("market_value"))
        .when(F.col("spot_rate").isNotNull(), F.col("market_value") * F.col("spot_rate"))
        .otherwise(F.col("market_value")),
    )

    # Drop the join key columns from FX table
    df_enriched = df_enriched.drop("base_ccy", "spot_rate")

    return df_enriched
