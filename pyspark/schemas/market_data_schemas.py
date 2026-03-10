"""Market data schemas converted from dml/market_data_record.dml."""

from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# market_data_raw_t  (18 fields)
# ---------------------------------------------------------------------------
MARKET_DATA_RAW_SCHEMA = StructType([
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

# ---------------------------------------------------------------------------
# eod_price_t  (18 fields)
# ---------------------------------------------------------------------------
EOD_PRICE_SCHEMA = StructType([
    StructField("instrument_id", StringType(), True),
    StructField("instrument_name", StringType(), True),
    StructField("instrument_type", StringType(), True),
    StructField("business_date", StringType(), True),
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
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# yield_curve_t  (12 fields)
# ---------------------------------------------------------------------------
YIELD_CURVE_SCHEMA = StructType([
    StructField("curve_name", StringType(), True),
    StructField("curve_type", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("tenor", StringType(), True),
    StructField("tenor_days", StringType(), True),
    StructField("rate", DecimalType(18, 8), True),
    StructField("discount_factor", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("interpolation_method", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# fx_rate_t  (15 fields)
# ---------------------------------------------------------------------------
FX_RATE_SCHEMA = StructType([
    StructField("ccy_pair", StringType(), True),
    StructField("base_ccy", StringType(), True),
    StructField("quote_ccy", StringType(), True),
    StructField("business_date", StringType(), True),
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
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# vol_surface_t  (11 fields)
# ---------------------------------------------------------------------------
VOL_SURFACE_SCHEMA = StructType([
    StructField("surface_name", StringType(), True),
    StructField("underlying_id", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("expiry_tenor", StringType(), True),
    StructField("expiry_days", StringType(), True),
    StructField("strike_type", StringType(), True),
    StructField("strike_value", DecimalType(18, 8), True),
    StructField("implied_vol", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# credit_spread_t  (15 fields)
# ---------------------------------------------------------------------------
CREDIT_SPREAD_SCHEMA = StructType([
    StructField("entity_ref", StringType(), True),
    StructField("entity_type", StringType(), True),
    StructField("seniority", StringType(), True),
    StructField("restructuring_type", StringType(), True),
    StructField("ccy_code", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("tenor", StringType(), True),
    StructField("tenor_days", StringType(), True),
    StructField("spread_bps", DecimalType(18, 8), True),
    StructField("hazard_rate", DecimalType(18, 8), True),
    StructField("survival_prob", DecimalType(18, 8), True),
    StructField("recovery_rate", DecimalType(18, 8), True),
    StructField("data_source", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", StringType(), True),
])
