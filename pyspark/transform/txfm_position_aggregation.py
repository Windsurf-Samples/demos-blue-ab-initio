"""Position aggregation transform.

Migrated from mp/transform/txfm_position_aggregation.mp (150 lines).

Two phases:
  1. read_and_enrich  - Read positions, FX rates, EOD prices; derive asset
                        class; FX conversion; price lookup
  2. aggregate_and_output - GroupBy rollup on (book, desk, entity, asset_class,
                            business_date) with sum/count aggregations
"""

import logging
import sys
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from schemas.market_data_schemas import eod_price_t, fx_rate_t
from schemas.position_schemas import position_raw_t
from utils.config_loader import load_config
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


def _derive_asset_class(product_type_col: str = "product_type") -> F.Column:
    """Derive asset class from product_type."""
    col = F.upper(F.col(product_type_col))
    return (
        F.when(col.rlike("IRS|FRA|SWAP|SWAPTION|CAP|FLOOR|INTEREST"), F.lit("IR"))
        .when(col.rlike("FX|NDF|CURRENCY"), F.lit("FX"))
        .when(col.rlike("EQUITY|CFD|ETF|STOCK"), F.lit("EQ"))
        .when(col.rlike("CDS|CDO|CLN|TRS|BOND|CREDIT"), F.lit("CR"))
        .when(col.rlike("COMMODITY|COMMOD"), F.lit("CO"))
        .otherwise(F.lit("OTHER"))
    )


# ── Phase 1: Read and Enrich ───────────────────────────────────────────────

def read_and_enrich(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> DataFrame:
    """Read positions, FX rates, EOD prices and enrich."""
    extract_dir = config["directories"]["extract"]

    df_pos = spark.read.csv(
        f"{extract_dir}/positions_all_{business_date}.dat",
        sep="|", header=True, schema=position_raw_t,
    )
    df_fx = spark.read.csv(
        f"{extract_dir}/fx_rates_{business_date}.dat",
        sep="|", header=True, schema=fx_rate_t,
    )
    df_prices = spark.read.csv(
        f"{extract_dir}/eod_prices_{business_date}.dat",
        sep="|", header=True, schema=eod_price_t,
    )

    # Derive asset class (lines 49-63)
    df_pos = df_pos.withColumn("asset_class", _derive_asset_class("product_type"))
    df_pos = df_pos.withColumn(
        "business_date", F.to_date(F.col("business_date")),
    )

    # FX conversion lookup on instrument_ccy = base_ccy (lines 72-89)
    df_fx_gbp = df_fx.filter(F.col("quote_ccy") == "GBP").select(
        F.col("base_ccy"),
        F.col("spot_rate").alias("fx_rate_to_gbp"),
    )

    df_pos = df_pos.join(
        df_fx_gbp,
        df_pos["instrument_ccy"] == df_fx_gbp["base_ccy"],
        "left",
    ).drop("base_ccy")

    # GBP conversion: if ccy is GBP use as-is, else multiply by FX rate
    df_pos = df_pos.withColumn(
        "market_value_gbp",
        F.when(F.col("instrument_ccy") == "GBP", F.col("market_value_local"))
        .when(F.col("fx_rate_to_gbp").isNotNull(),
              F.col("market_value_local") * F.col("fx_rate_to_gbp"))
        .otherwise(F.col("market_value_local")),
    ).withColumn(
        "unrealised_pnl_gbp",
        F.when(F.col("instrument_ccy") == "GBP", F.col("unrealised_pnl"))
        .when(F.col("fx_rate_to_gbp").isNotNull(),
              F.col("unrealised_pnl") * F.col("fx_rate_to_gbp"))
        .otherwise(F.col("unrealised_pnl")),
    )

    # Price lookup on instrument_id (lines 98-103)
    df_price_lookup = df_prices.select(
        F.col("instrument_id").alias("price_instrument_id"),
        F.col("close_price").alias("current_price"),
    )

    df_pos = df_pos.join(
        df_price_lookup,
        df_pos["instrument_id"] == df_price_lookup["price_instrument_id"],
        "left",
    ).drop("price_instrument_id")

    # Add batch metadata
    df_pos = df_pos.withColumn("batch_id", F.lit(batch_id))
    df_pos = df_pos.withColumn("load_timestamp", F.current_timestamp())

    return df_pos


# ── Phase 2: Aggregate and Output ──────────────────────────────────────────

def aggregate_positions(df: DataFrame, batch_id: str) -> DataFrame:
    """Rollup positions by (book, desk, entity, asset_class, business_date).

    Aggregations (lines 111-128):
      sum(market_value_gbp), sum(unrealised_pnl_gbp),
      sum(delta), sum(gamma), sum(vega), sum(dv01),
      count(*), countDistinct(instrument_id)
    """
    return (
        df.groupBy("book_id", "desk_id", "entity_code",
                    "asset_class", "business_date")
        .agg(
            F.sum("market_value_gbp").alias("total_market_value_gbp"),
            F.sum("unrealised_pnl_gbp").alias("total_unrealised_pnl_gbp"),
            F.sum("delta").alias("total_delta"),
            F.sum("gamma").alias("total_gamma"),
            F.sum("vega").alias("total_vega"),
            F.sum(F.coalesce(F.col("delta"), F.lit(0))).alias("total_dv01"),
            F.count("*").cast("string").alias("position_count"),
            F.countDistinct("instrument_id").cast("string").alias("instrument_count"),
        )
        .withColumn("batch_id", F.lit(batch_id))
    )


# ── Main orchestrator ───────────────────────────────────────────────────────

def run_position_aggregation(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> tuple[str, str]:
    """Execute the full position aggregation pipeline.

    Returns (detail_path, aggregated_path).
    """
    output_dir = config["directories"]["output"]
    detail_path = f"{output_dir}/enriched_positions_{business_date}.dat"
    agg_path = f"{output_dir}/aggregated_positions_{business_date}.dat"

    # Phase 1
    df_enriched = read_and_enrich(spark, config, business_date, batch_id)

    df_enriched.write.csv(
        detail_path, sep="|", header=True, mode="overwrite",
    )
    logger.info("Wrote enriched positions to %s", detail_path)

    # Phase 2
    df_agg = aggregate_positions(df_enriched, batch_id)

    df_agg.write.csv(
        agg_path, sep="|", header=True, mode="overwrite",
    )
    logger.info("Wrote aggregated positions to %s", agg_path)
    return detail_path, agg_path


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="txfm-position-aggregation", config=config,
    )

    try:
        run_position_aggregation(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
