"""Position enrichment and aggregation.

Migrated from: mp/transform/txfm_position_aggregation.mp

Derives asset class, applies FX conversion to GBP, joins EOD prices, and
aggregates positions to the (book, desk, entity, asset_class, business_date)
grain.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# Asset-class product lists (same as trade enrichment, plus position-specific)
_IR_PRODUCTS = ["IRS", "FRA", "SWAP", "SWAPTION", "CAP", "FLOOR"]
_FX_PRODUCTS = ["FX_SPOT", "FX_FWD", "FX_SWAP", "FX_OPTION", "NDF"]
_EQ_PRODUCTS = ["EQUITY", "EQUITY_SWAP", "EQUITY_OPTION", "CFD", "ETF"]
_CR_PRODUCTS = ["CDS", "CDO", "CLN", "TRS", "BOND"]
_CO_PRODUCTS = ["COMMODITY", "COMMODITY_SWAP", "COMMODITY_OPTION"]


def _derive_asset_class(product_type_col: str = "product_type") -> F.Column:
    return (
        F.when(F.col(product_type_col).isin(_IR_PRODUCTS), F.lit("IR"))
        .when(F.col(product_type_col).isin(_FX_PRODUCTS), F.lit("FX"))
        .when(F.col(product_type_col).isin(_EQ_PRODUCTS), F.lit("EQ"))
        .when(F.col(product_type_col).isin(_CR_PRODUCTS), F.lit("CR"))
        .when(F.col(product_type_col).isin(_CO_PRODUCTS), F.lit("CO"))
        .otherwise(F.lit("OTHER"))
    )


def enrich_positions(
    df_positions: DataFrame,
    df_fx_rates: DataFrame,
    df_eod_prices: DataFrame,
) -> DataFrame:
    """Enrich raw positions with asset class, FX conversion, and EOD prices.

    Reference: txfm_position_aggregation.mp lines 46-104.

    Steps:
    1. Derive ``asset_class`` from ``product_type``.
    2. Join FX rates on ``instrument_ccy == base_ccy`` for GBP conversion.
    3. Join EOD prices on ``instrument_id`` to get ``current_price``.
    """
    # Step 1: derive asset class
    df = df_positions.withColumn("asset_class", _derive_asset_class("product_type"))

    # Step 2: FX conversion
    df_fx = df_fx_rates.select(
        F.col("base_ccy"),
        F.col("spot_rate").cast(DecimalType(18, 8)),
    ).dropDuplicates(["base_ccy"])

    df = df.join(df_fx, df["instrument_ccy"] == df_fx["base_ccy"], "left")

    df = (
        df
        .withColumn(
            "fx_rate_to_gbp",
            F.when(F.col("instrument_ccy") == "GBP", F.lit(1.0).cast(DecimalType(18, 8)))
            .when(F.col("spot_rate").isNotNull(), F.col("spot_rate"))
            .otherwise(F.lit(1.0).cast(DecimalType(18, 8))),
        )
        .withColumn(
            "market_value_gbp",
            F.when(F.col("instrument_ccy") == "GBP", F.col("market_value_local"))
            .when(F.col("spot_rate").isNotNull(), F.col("market_value_local") * F.col("spot_rate"))
            .otherwise(F.col("market_value_local")),
        )
        .withColumn(
            "unrealised_pnl_gbp",
            F.when(F.col("instrument_ccy") == "GBP", F.col("unrealised_pnl"))
            .when(F.col("spot_rate").isNotNull(), F.col("unrealised_pnl") * F.col("spot_rate"))
            .otherwise(F.col("unrealised_pnl")),
        )
        .drop("base_ccy", "spot_rate")
    )

    # Step 3: EOD price lookup
    df_prices = df_eod_prices.select(
        F.col("instrument_id").alias("price_instrument_id"),
        F.col("close_price").cast(DecimalType(18, 8)).alias("current_price"),
    ).dropDuplicates(["price_instrument_id"])

    df = df.join(
        df_prices,
        df["instrument_id"] == df_prices["price_instrument_id"],
        "left",
    ).drop("price_instrument_id")

    # Add placeholder columns expected by position_enriched_t but not computed here
    for col_name in [
        "cost_value_local", "cost_value_gbp",
        "realised_pnl_local", "realised_pnl_gbp",
        "weighted_avg_price", "dv01", "cs01",
    ]:
        if col_name not in df.columns:
            df = df.withColumn(col_name, F.lit(None).cast(DecimalType(25, 6)))

    if "trade_count" not in df.columns:
        df = df.withColumn("trade_count", F.lit(None).cast("string"))
    if "batch_id" not in df.columns:
        df = df.withColumn("batch_id", F.lit(None).cast("string"))
    if "load_timestamp" not in df.columns:
        df = df.withColumn("load_timestamp", F.lit(None).cast("string"))

    # Rename unrealised_pnl to unrealised_pnl_local for enriched schema
    if "unrealised_pnl" in df.columns and "unrealised_pnl_local" not in df.columns:
        df = df.withColumnRenamed("unrealised_pnl", "unrealised_pnl_local")

    return df


def aggregate_positions(df_enriched: DataFrame) -> DataFrame:
    """Aggregate enriched positions by (book_id, desk_id, entity_code, asset_class, business_date).

    Reference: txfm_position_aggregation.mp lines 111-128.
    """
    return (
        df_enriched
        .groupBy("book_id", "desk_id", "entity_code", "asset_class", "business_date")
        .agg(
            F.sum("market_value_gbp").alias("total_market_value_gbp"),
            F.sum("unrealised_pnl_gbp").alias("total_unrealised_pnl_gbp"),
            F.sum("delta").alias("total_delta"),
            F.sum("gamma").alias("total_gamma"),
            F.sum("vega").alias("total_vega"),
            F.sum("dv01").alias("total_dv01"),
            F.count("*").cast("string").alias("position_count"),
            F.countDistinct("instrument_id").cast("string").alias("instrument_count"),
        )
        .withColumn("batch_id", F.lit(None).cast("string"))
    )
