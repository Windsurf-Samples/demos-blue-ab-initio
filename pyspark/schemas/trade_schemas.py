"""Trade schemas converted from dml/trade_record.dml.

Type mappings:
  string(",") -> StringType()
  decimal(",") -> DecimalType(25, 6) (general), DecimalType(18, 8) (price fields)
  date fields -> DateType() (kept as StringType here since source is string-formatted)
  timestamp fields -> TimestampType() (kept as StringType for raw ingestion)
"""

from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# trade_record_t  (canonical / conformed trade schema, 42 fields in DML)
# Maps to GMRD_CORE_DB.TRD_TRADES
# ---------------------------------------------------------------------------
TRADE_RECORD_SCHEMA = StructType([
    StructField("trade_id", StringType(), True),
    StructField("trade_version", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("source_trade_ref", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("trade_status", StringType(), True),
    StructField("trade_type", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("product_subtype", StringType(), True),
    StructField("asset_class", StringType(), True),
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("entity_code", StringType(), True),
    StructField("trader_id", StringType(), True),
    StructField("counterparty_id", StringType(), True),
    StructField("counterparty_name", StringType(), True),
    StructField("trade_date", StringType(), True),
    StructField("settlement_date", StringType(), True),
    StructField("maturity_date", StringType(), True),
    StructField("effective_date", StringType(), True),
    StructField("notional_amount", DecimalType(25, 6), True),
    StructField("notional_ccy", StringType(), True),
    StructField("notional_amount_gbp", DecimalType(25, 6), True),
    StructField("settlement_amount", DecimalType(25, 6), True),
    StructField("settlement_ccy", StringType(), True),
    StructField("trade_price", DecimalType(18, 8), True),
    StructField("market_value", DecimalType(25, 6), True),
    StructField("market_value_ccy", StringType(), True),
    StructField("market_value_gbp", DecimalType(25, 6), True),
    StructField("underlying_asset_id", StringType(), True),
    StructField("underlying_asset_name", StringType(), True),
    StructField("strike_price", DecimalType(18, 8), True),
    StructField("option_type", StringType(), True),
    StructField("buy_sell_ind", StringType(), True),
    StructField("long_short_ind", StringType(), True),
    StructField("is_internal", StringType(), True),
    StructField("netting_set_id", StringType(), True),
    StructField("hedge_flag", StringType(), True),
    StructField("hedge_designation", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", StringType(), True),
])

# ---------------------------------------------------------------------------
# trade_calypso_raw_t  (27 fields)
# ---------------------------------------------------------------------------
TRADE_CALYPSO_RAW_SCHEMA = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("trade_ref", StringType(), True),
    StructField("trade_version", StringType(), True),
    StructField("trade_status", StringType(), True),
    StructField("trade_type", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("product_subtype", StringType(), True),
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("trader_id", StringType(), True),
    StructField("counterparty_id", StringType(), True),
    StructField("counterparty_name", StringType(), True),
    StructField("trade_date", StringType(), True),
    StructField("settlement_date", StringType(), True),
    StructField("maturity_date", StringType(), True),
    StructField("notional_amount", StringType(), True),
    StructField("notional_ccy", StringType(), True),
    StructField("settlement_amount", StringType(), True),
    StructField("settlement_ccy", StringType(), True),
    StructField("trade_price", StringType(), True),
    StructField("market_value", StringType(), True),
    StructField("market_value_ccy", StringType(), True),
    StructField("underlying_asset", StringType(), True),
    StructField("strike_price", StringType(), True),
    StructField("option_type", StringType(), True),
    StructField("buy_sell_ind", StringType(), True),
    StructField("long_short_ind", StringType(), True),
    StructField("raw_payload", StringType(), True),
])

# ---------------------------------------------------------------------------
# trade_murex_raw_t  (28 fields)
# ---------------------------------------------------------------------------
TRADE_MUREX_RAW_SCHEMA = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("mx_trade_id", StringType(), True),
    StructField("mx_version", StringType(), True),
    StructField("mx_status", StringType(), True),
    StructField("mx_trade_type", StringType(), True),
    StructField("mx_product_family", StringType(), True),
    StructField("mx_product_type", StringType(), True),
    StructField("mx_portfolio", StringType(), True),
    StructField("mx_book", StringType(), True),
    StructField("mx_desk", StringType(), True),
    StructField("mx_trader", StringType(), True),
    StructField("mx_cpty_code", StringType(), True),
    StructField("mx_cpty_long_name", StringType(), True),
    StructField("mx_trade_date", StringType(), True),
    StructField("mx_value_date", StringType(), True),
    StructField("mx_maturity_date", StringType(), True),
    StructField("mx_nominal", StringType(), True),
    StructField("mx_nominal_ccy", StringType(), True),
    StructField("mx_settle_amount", StringType(), True),
    StructField("mx_settle_ccy", StringType(), True),
    StructField("mx_price", StringType(), True),
    StructField("mx_mkt_value", StringType(), True),
    StructField("mx_mkt_value_ccy", StringType(), True),
    StructField("mx_underlying", StringType(), True),
    StructField("mx_strike", StringType(), True),
    StructField("mx_buy_sell", StringType(), True),
    StructField("raw_payload", StringType(), True),
])

# ---------------------------------------------------------------------------
# trade_summit_raw_t  (27 fields)
# ---------------------------------------------------------------------------
TRADE_SUMMIT_RAW_SCHEMA = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("smt_deal_no", StringType(), True),
    StructField("smt_version_no", StringType(), True),
    StructField("smt_deal_status", StringType(), True),
    StructField("smt_deal_type", StringType(), True),
    StructField("smt_product_class", StringType(), True),
    StructField("smt_product_group", StringType(), True),
    StructField("smt_folder", StringType(), True),
    StructField("smt_book", StringType(), True),
    StructField("smt_desk", StringType(), True),
    StructField("smt_entity", StringType(), True),
    StructField("smt_cpty_id", StringType(), True),
    StructField("smt_cpty_name", StringType(), True),
    StructField("smt_trade_date", StringType(), True),
    StructField("smt_settle_date", StringType(), True),
    StructField("smt_maturity_date", StringType(), True),
    StructField("smt_notional", StringType(), True),
    StructField("smt_notional_ccy", StringType(), True),
    StructField("smt_principal", StringType(), True),
    StructField("smt_principal_ccy", StringType(), True),
    StructField("smt_rate", StringType(), True),
    StructField("smt_mkt_value", StringType(), True),
    StructField("smt_mkt_value_ccy", StringType(), True),
    StructField("smt_underlying_id", StringType(), True),
    StructField("smt_strike_rate", StringType(), True),
    StructField("smt_direction", StringType(), True),
    StructField("raw_payload", StringType(), True),
])
