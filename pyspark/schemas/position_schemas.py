"""PySpark StructType schemas from dml/position_record.dml.

Record types:
  - position_raw_t: Raw position format (23 fields)
  - position_enriched_t: Enriched format (33 fields)
  - position_aggregated_t: Aggregated by book/desk/entity (14 fields)
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

position_raw_t = StructType([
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

position_enriched_t = StructType([
    StructField("position_id", StringType(), True),
    StructField("business_date", DateType(), True),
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
    StructField("load_timestamp", TimestampType(), True),
])

position_aggregated_t = StructType([
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("entity_code", StringType(), True),
    StructField("asset_class", StringType(), True),
    StructField("business_date", DateType(), True),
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
