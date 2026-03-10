"""Trade enrichment transform.

Migrated from mp/transform/txfm_trade_enrichment.mp (240 lines).

Three phases:
  1. read_sources  - Read Calypso, Murex, Summit extract files + FX rates
  2. normalise     - Map source-specific fields to common trade_record_t
  3. enrich        - Union, join FX rates, convert to GBP
"""

import logging
import sys
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from schemas.market_data_schemas import fx_rate_t
from schemas.trade_schemas import (
    trade_calypso_raw_t,
    trade_murex_raw_t,
    trade_summit_raw_t,
)
from utils.config_loader import load_config
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


# ── Asset class derivation ──────────────────────────────────────────────────

def _derive_asset_class(product_type_col: str = "product_type") -> F.Column:
    """Derive asset class from product_type using ``F.when()`` chains.

    Mapping: IR / FX / EQ / CR / CO / OTHER
    """
    col = F.upper(F.col(product_type_col))
    return (
        F.when(col.rlike("IRS|FRA|SWAP|SWAPTION|CAP|FLOOR|INTEREST"), F.lit("IR"))
        .when(col.rlike("FX|NDF|CURRENCY"), F.lit("FX"))
        .when(col.rlike("EQUITY|CFD|ETF|STOCK"), F.lit("EQ"))
        .when(col.rlike("CDS|CDO|CLN|TRS|BOND|CREDIT"), F.lit("CR"))
        .when(col.rlike("COMMODITY|COMMOD"), F.lit("CO"))
        .otherwise(F.lit("OTHER"))
    )


# ── Phase 1: Read sources ──────────────────────────────────────────────────

def read_sources(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """Read source extract files and FX rates."""
    extract_dir = config["directories"]["extract"]

    df_calypso = spark.read.csv(
        f"{extract_dir}/calypso_trades_{business_date}.dat",
        sep="|", header=True, schema=trade_calypso_raw_t,
    )
    df_murex = spark.read.csv(
        f"{extract_dir}/murex_trades_{business_date}.dat",
        sep="|", header=True, schema=trade_murex_raw_t,
    )
    df_summit = spark.read.csv(
        f"{extract_dir}/summit_trades_{business_date}.dat",
        sep="|", header=True, schema=trade_summit_raw_t,
    )
    df_fx = spark.read.csv(
        f"{extract_dir}/fx_rates_{business_date}.dat",
        sep="|", header=True, schema=fx_rate_t,
    )
    return df_calypso, df_murex, df_summit, df_fx


# ── Phase 2: Normalise ─────────────────────────────────────────────────────

def normalise_calypso(df: DataFrame, business_date: str, batch_id: str) -> DataFrame:
    """Normalise Calypso raw fields to common trade schema."""
    return df.select(
        F.concat(F.lit("CAL_"), F.col("trade_ref")).alias("trade_id"),
        F.col("trade_version"),
        F.lit("CALYPSO").alias("source_system"),
        F.col("trade_ref").alias("source_trade_ref"),
        F.to_date(F.lit(business_date)).alias("business_date"),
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
        F.to_date(F.col("trade_date")).alias("trade_date"),
        F.to_date(F.col("settlement_date")).alias("settlement_date"),
        F.to_date(F.col("maturity_date")).alias("maturity_date"),
        F.to_date(F.col("trade_date")).alias("effective_date"),
        F.col("notional_amount").cast("decimal(25,6)").alias("notional_amount"),
        F.col("notional_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("notional_amount_gbp"),
        F.col("settlement_amount").cast("decimal(25,6)").alias("settlement_amount"),
        F.col("settlement_ccy"),
        F.col("trade_price").cast("decimal(18,8)").alias("trade_price"),
        F.col("market_value").cast("decimal(25,6)").alias("market_value"),
        F.col("market_value_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("market_value_gbp"),
        F.col("underlying_asset").alias("underlying_asset_id"),
        F.lit(None).cast("string").alias("underlying_asset_name"),
        F.col("strike_price").cast("decimal(18,8)").alias("strike_price"),
        F.col("option_type"),
        F.col("buy_sell_ind"),
        F.col("long_short_ind"),
        F.lit("N").alias("is_internal"),
        F.lit(None).cast("string").alias("netting_set_id"),
        F.lit(None).cast("string").alias("hedge_flag"),
        F.lit(None).cast("string").alias("hedge_designation"),
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("load_timestamp"),
    )


def normalise_murex(df: DataFrame, business_date: str, batch_id: str) -> DataFrame:
    """Normalise Murex raw fields (mx_* prefix) to common trade schema."""
    return df.select(
        F.concat(F.lit("MX_"), F.col("mx_trade_id")).alias("trade_id"),
        F.col("mx_version").alias("trade_version"),
        F.lit("MUREX").alias("source_system"),
        F.col("mx_trade_id").alias("source_trade_ref"),
        F.to_date(F.lit(business_date)).alias("business_date"),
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
        F.to_date(F.col("mx_trade_date")).alias("trade_date"),
        F.to_date(F.col("mx_value_date")).alias("settlement_date"),
        F.to_date(F.col("mx_maturity_date")).alias("maturity_date"),
        F.to_date(F.col("mx_trade_date")).alias("effective_date"),
        F.col("mx_nominal").cast("decimal(25,6)").alias("notional_amount"),
        F.col("mx_nominal_ccy").alias("notional_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("notional_amount_gbp"),
        F.col("mx_settle_amount").cast("decimal(25,6)").alias("settlement_amount"),
        F.col("mx_settle_ccy").alias("settlement_ccy"),
        F.col("mx_price").cast("decimal(18,8)").alias("trade_price"),
        F.col("mx_mkt_value").cast("decimal(25,6)").alias("market_value"),
        F.col("mx_mkt_value_ccy").alias("market_value_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("market_value_gbp"),
        F.col("mx_underlying").alias("underlying_asset_id"),
        F.lit(None).cast("string").alias("underlying_asset_name"),
        F.col("mx_strike").cast("decimal(18,8)").alias("strike_price"),
        F.lit(None).cast("string").alias("option_type"),
        F.col("mx_buy_sell").alias("buy_sell_ind"),
        F.lit(None).cast("string").alias("long_short_ind"),
        F.lit("N").alias("is_internal"),
        F.lit(None).cast("string").alias("netting_set_id"),
        F.lit(None).cast("string").alias("hedge_flag"),
        F.lit(None).cast("string").alias("hedge_designation"),
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("load_timestamp"),
    )


def normalise_summit(df: DataFrame, business_date: str, batch_id: str) -> DataFrame:
    """Normalise Summit raw fields (smt_* prefix) to common trade schema."""
    return df.select(
        F.concat(F.lit("SMT_"), F.col("smt_deal_no")).alias("trade_id"),
        F.col("smt_version_no").alias("trade_version"),
        F.lit("SUMMIT").alias("source_system"),
        F.col("smt_deal_no").alias("source_trade_ref"),
        F.to_date(F.lit(business_date)).alias("business_date"),
        F.col("smt_deal_status").alias("trade_status"),
        F.col("smt_deal_type").alias("trade_type"),
        F.col("smt_product_class").alias("product_type"),
        F.col("smt_product_group").alias("product_subtype"),
        _derive_asset_class("smt_product_class").alias("asset_class"),
        F.col("smt_book").alias("book_id"),
        F.col("smt_desk").alias("desk_id"),
        F.coalesce(
            F.col("smt_entity"),
            F.substring(F.col("smt_book"), 1, 4),
        ).alias("entity_code"),
        F.lit(None).cast("string").alias("trader_id"),
        F.col("smt_cpty_id").alias("counterparty_id"),
        F.col("smt_cpty_name").alias("counterparty_name"),
        F.to_date(F.col("smt_trade_date")).alias("trade_date"),
        F.to_date(F.col("smt_settle_date")).alias("settlement_date"),
        F.to_date(F.col("smt_maturity_date")).alias("maturity_date"),
        F.to_date(F.col("smt_trade_date")).alias("effective_date"),
        F.col("smt_notional").cast("decimal(25,6)").alias("notional_amount"),
        F.col("smt_notional_ccy").alias("notional_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("notional_amount_gbp"),
        F.col("smt_principal").cast("decimal(25,6)").alias("settlement_amount"),
        F.col("smt_principal_ccy").alias("settlement_ccy"),
        F.col("smt_rate").cast("decimal(18,8)").alias("trade_price"),
        F.col("smt_mkt_value").cast("decimal(25,6)").alias("market_value"),
        F.col("smt_mkt_value_ccy").alias("market_value_ccy"),
        F.lit(None).cast("decimal(25,6)").alias("market_value_gbp"),
        F.col("smt_underlying_id").alias("underlying_asset_id"),
        F.lit(None).cast("string").alias("underlying_asset_name"),
        F.col("smt_strike_rate").cast("decimal(18,8)").alias("strike_price"),
        F.lit(None).cast("string").alias("option_type"),
        F.col("smt_direction").alias("buy_sell_ind"),
        F.lit(None).cast("string").alias("long_short_ind"),
        F.lit("N").alias("is_internal"),
        F.lit(None).cast("string").alias("netting_set_id"),
        F.lit(None).cast("string").alias("hedge_flag"),
        F.lit(None).cast("string").alias("hedge_designation"),
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("load_timestamp"),
    )


# ── Phase 3: Enrich ────────────────────────────────────────────────────────

def enrich_with_fx(
    df_trades: DataFrame,
    df_fx: DataFrame,
) -> DataFrame:
    """Union normalised DataFrames and convert notional/MV to GBP.

    Logic from lines 214-226 of the .mp file:
      - If notional_ccy == 'GBP', use as-is
      - If FX rate found (left join on notional_ccy = base_ccy),
        multiply by spot_rate
      - Else use original amount
    """
    df_fx_gbp = df_fx.filter(F.col("quote_ccy") == "GBP").select(
        F.col("base_ccy"),
        F.col("spot_rate"),
    )

    df = df_trades.join(
        df_fx_gbp,
        df_trades["notional_ccy"] == df_fx_gbp["base_ccy"],
        "left",
    )

    df = df.withColumn(
        "notional_amount_gbp",
        F.when(F.col("notional_ccy") == "GBP", F.col("notional_amount"))
        .when(F.col("spot_rate").isNotNull(),
              F.col("notional_amount") * F.col("spot_rate"))
        .otherwise(F.col("notional_amount")),
    ).withColumn(
        "market_value_gbp",
        F.when(F.col("market_value_ccy") == "GBP", F.col("market_value"))
        .when(F.col("spot_rate").isNotNull(),
              F.col("market_value") * F.col("spot_rate"))
        .otherwise(F.col("market_value")),
    )

    df = df.drop("base_ccy", "spot_rate")
    return df


# ── Main orchestrator ───────────────────────────────────────────────────────

def run_trade_enrichment(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> str:
    """Execute the full trade enrichment pipeline.

    Returns the output file path.
    """
    output_dir = config["directories"]["output"]
    output_path = f"{output_dir}/enriched_trades_{business_date}.dat"

    # Phase 1: read sources
    df_cal, df_mx, df_smt, df_fx = read_sources(spark, config, business_date)

    # Phase 2: normalise
    norm_cal = normalise_calypso(df_cal, business_date, batch_id)
    norm_mx = normalise_murex(df_mx, business_date, batch_id)
    norm_smt = normalise_summit(df_smt, business_date, batch_id)

    # Union
    df_all = norm_cal.unionByName(norm_mx).unionByName(norm_smt)

    # Phase 3: enrich with FX
    df_enriched = enrich_with_fx(df_all, df_fx)

    df_enriched.write.csv(
        output_path, sep="|", header=True, mode="overwrite",
    )

    row_count = df_enriched.count()
    logger.info("Enriched %d trades, output: %s", row_count, output_path)
    return output_path


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="txfm-trade-enrichment", config=config,
    )

    try:
        run_trade_enrichment(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
