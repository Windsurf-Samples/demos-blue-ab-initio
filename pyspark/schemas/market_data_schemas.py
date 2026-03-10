"""PySpark StructType schemas from dml/market_data_record.dml.

Record types:
  - market_data_raw_t: Generic raw feed format
  - eod_price_t: End-of-day prices with OHLC, volume, settlement
  - yield_curve_t: Interest rate curves with tenor, rate, discount factor
  - fx_rate_t: Spot and forward FX rates
  - vol_surface_t: Volatility surfaces with strike/expiry dimensions
  - credit_spread_t: Credit spreads with hazard rates
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

market_data_raw_t = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("market_data_id", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("instrument_type", StringType(), True),
    StructField("instrument_id", StringType(), True),
    StructField("instrument_name", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("mid_price", DecimalType(18, 8), True),
    StructField("bid_price", DecimalType(18, 8), True),
    StructField("ask_price", DecimalType(18, 8), True),
    StructField("close_price", DecimalType(18, 8), True),
    StructField("volume", DecimalType(25, 6), True),
    StructField("yield_value", DecimalType(18, 8), True),
    StructField("volatility", DecimalType(18, 8), True),
    StructField("tenor", StringType(), True),
    StructField("curve_name", StringType(), True),
])

eod_price_t = StructType([
    StructField("instrument_id", StringType(), True),
    StructField("instrument_name", StringType(), True),
    StructField("instrument_type", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("data_source", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("mid_price", DecimalType(18, 8), True),
    StructField("bid_price", DecimalType(18, 8), True),
    StructField("ask_price", DecimalType(18, 8), True),
    StructField("open_price", DecimalType(18, 8), True),
    StructField("high_price", DecimalType(18, 8), True),
    StructField("low_price", DecimalType(18, 8), True),
    StructField("close_price", DecimalType(18, 8), True),
    StructField("volume", DecimalType(25, 6), True),
    StructField("settlement_price", DecimalType(18, 8), True),
    StructField("price_status", StringType(), True),
    StructField("stale_flag", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

yield_curve_t = StructType([
    StructField("curve_name", StringType(), True),
    StructField("curve_type", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("tenor", StringType(), True),
    StructField("tenor_days", StringType(), True),
    StructField("rate", DecimalType(18, 8), True),
    StructField("discount_factor", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("interpolation_method", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

fx_rate_t = StructType([
    StructField("ccy_pair", StringType(), True),
    StructField("base_ccy", StringType(), True),
    StructField("quote_ccy", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("spot_rate", DecimalType(18, 8), True),
    StructField("spot_bid", DecimalType(18, 8), True),
    StructField("spot_ask", DecimalType(18, 8), True),
    StructField("fwd_1m", DecimalType(18, 8), True),
    StructField("fwd_3m", DecimalType(18, 8), True),
    StructField("fwd_6m", DecimalType(18, 8), True),
    StructField("fwd_1y", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("fixing_type", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

vol_surface_t = StructType([
    StructField("surface_name", StringType(), True),
    StructField("underlying_id", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("expiry_tenor", StringType(), True),
    StructField("expiry_days", StringType(), True),
    StructField("strike_type", StringType(), True),
    StructField("strike_value", DecimalType(18, 8), True),
    StructField("implied_vol", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

credit_spread_t = StructType([
    StructField("entity_ref", StringType(), True),
    StructField("entity_type", StringType(), True),
    StructField("seniority", StringType(), True),
    StructField("restructuring_type", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("tenor", StringType(), True),
    StructField("tenor_days", StringType(), True),
    StructField("spread_bps", DecimalType(18, 8), True),
    StructField("hazard_rate", DecimalType(18, 8), True),
    StructField("survival_prob", DecimalType(18, 8), True),
    StructField("recovery_rate", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])
