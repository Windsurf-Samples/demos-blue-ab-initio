"""Position schemas converted from dml/position_record.dml."""

from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# position_raw_t  (23 fields)
# ---------------------------------------------------------------------------
POSITION_RAW_SCHEMA = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("position_id", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("entity_code", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("instrument_id", StringType(), True),
    StructField("instrument_name", StringType(), True),
    StructField("instrument_ccy", StringType(), True),
    StructField("quantity", DecimalType(25, 6), True),
    StructField("market_value_local", DecimalType(25, 6), True),
    StructField("market_value_base", DecimalType(25, 6), True),
    StructField("base_ccy", StringType(), True),
    StructField("accrued_interest", DecimalType(25, 6), True),
    StructField("unrealised_pnl", DecimalType(25, 6), True),
    StructField("delta", DecimalType(25, 6), True),
    StructField("gamma", DecimalType(25, 6), True),
    StructField("vega", DecimalType(25, 6), True),
    StructField("theta", DecimalType(25, 6), True),
    StructField("rho", DecimalType(25, 6), True),
])

# ---------------------------------------------------------------------------
# position_enriched_t  (33 fields)
# ---------------------------------------------------------------------------
POSITION_ENRICHED_SCHEMA = StructType([
    StructField("position_id", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("entity_code", StringType(), True),
    StructField("asset_class", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("instrument_id", StringType(), True),
    StructField("instrument_name", StringType(), True),
    StructField("instrument_ccy", StringType(), True),
    StructField("quantity", DecimalType(25, 6), True),
    StructField("market_value_local", DecimalType(25, 6), True),
    StructField("market_value_gbp", DecimalType(25, 6), True),
    StructField("cost_value_local", DecimalType(25, 6), True),
    StructField("cost_value_gbp", DecimalType(25, 6), True),
    StructField("accrued_interest", DecimalType(25, 6), True),
    StructField("unrealised_pnl_local", DecimalType(25, 6), True),
    StructField("unrealised_pnl_gbp", DecimalType(25, 6), True),
    StructField("realised_pnl_local", DecimalType(25, 6), True),
    StructField("realised_pnl_gbp", DecimalType(25, 6), True),
    StructField("weighted_avg_price", DecimalType(18, 8), True),
    StructField("current_price", DecimalType(18, 8), True),
    StructField("fx_rate_to_gbp", DecimalType(18, 8), True),
    StructField("delta", DecimalType(25, 6), True),
    StructField("gamma", DecimalType(25, 6), True),
    StructField("vega", DecimalType(25, 6), True),
    StructField("theta", DecimalType(25, 6), True),
    StructField("rho", DecimalType(25, 6), True),
    StructField("dv01", DecimalType(25, 6), True),
    StructField("cs01", DecimalType(25, 6), True),
    StructField("trade_count", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# position_aggregated_t  (14 fields)
# ---------------------------------------------------------------------------
POSITION_AGGREGATED_SCHEMA = StructType([
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("entity_code", StringType(), True),
    StructField("asset_class", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("total_market_value_gbp", DecimalType(25, 6), True),
    StructField("total_unrealised_pnl_gbp", DecimalType(25, 6), True),
    StructField("total_delta", DecimalType(25, 6), True),
    StructField("total_gamma", DecimalType(25, 6), True),
    StructField("total_vega", DecimalType(25, 6), True),
    StructField("total_dv01", DecimalType(25, 6), True),
    StructField("position_count", StringType(), True),
    StructField("instrument_count", StringType(), True),
    StructField("batch_id", StringType(), True),
])
