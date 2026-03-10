"""Tests for PySpark schema definitions.

Validates that each StructType has the expected number of fields and that
field names match the original DML definitions.
"""

import pytest

from schemas.trade_schemas import (
    TRADE_CALYPSO_RAW_SCHEMA,
    TRADE_MUREX_RAW_SCHEMA,
    TRADE_RECORD_SCHEMA,
    TRADE_SUMMIT_RAW_SCHEMA,
)
from schemas.position_schemas import (
    POSITION_AGGREGATED_SCHEMA,
    POSITION_ENRICHED_SCHEMA,
    POSITION_RAW_SCHEMA,
)
from schemas.market_data_schemas import (
    CREDIT_SPREAD_SCHEMA,
    EOD_PRICE_SCHEMA,
    FX_RATE_SCHEMA,
    MARKET_DATA_RAW_SCHEMA,
    VOL_SURFACE_SCHEMA,
    YIELD_CURVE_SCHEMA,
)
from schemas.counterparty_schemas import (
    COUNTERPARTY_CONFORMED_SCHEMA,
    COUNTERPARTY_HIERARCHY_SCHEMA,
    COUNTERPARTY_RAW_SCHEMA,
)
from schemas.audit_schemas import (
    BATCH_CONTROL_SCHEMA,
    DATA_LINEAGE_SCHEMA,
    DATA_QUALITY_LOG_SCHEMA,
    RECONCILIATION_SCHEMA,
)

from pyspark.sql.types import DecimalType, StringType


# ── Field-count tests ─────────────────────────────────────────────────────

@pytest.mark.parametrize("schema, expected_count", [
    (TRADE_RECORD_SCHEMA, 41),           # 41 fields in trade_record_t
    (TRADE_CALYPSO_RAW_SCHEMA, 29),      # 29 fields
    (TRADE_MUREX_RAW_SCHEMA, 28),        # 28 fields
    (TRADE_SUMMIT_RAW_SCHEMA, 28),       # 28 fields
    (POSITION_RAW_SCHEMA, 23),           # 23 fields
    (POSITION_ENRICHED_SCHEMA, 34),      # 34 fields (incl load_timestamp)
    (POSITION_AGGREGATED_SCHEMA, 14),    # 14 fields
    (MARKET_DATA_RAW_SCHEMA, 18),        # 18 fields
    (EOD_PRICE_SCHEMA, 19),              # 19 fields (incl load_timestamp)
    (YIELD_CURVE_SCHEMA, 12),            # 12 fields
    (FX_RATE_SCHEMA, 15),                # 15 fields
    (VOL_SURFACE_SCHEMA, 11),            # 11 fields
    (CREDIT_SPREAD_SCHEMA, 15),          # 15 fields
    (COUNTERPARTY_RAW_SCHEMA, 19),       # 19 fields
    (COUNTERPARTY_CONFORMED_SCHEMA, 32), # 32 fields
    (COUNTERPARTY_HIERARCHY_SCHEMA, 11), # 11 fields
    (BATCH_CONTROL_SCHEMA, 13),          # 13 fields
    (DATA_QUALITY_LOG_SCHEMA, 13),       # 13 fields
    (DATA_LINEAGE_SCHEMA, 18),           # 18 fields
    (RECONCILIATION_SCHEMA, 17),         # 17 fields
])
def test_schema_field_counts(schema, expected_count):
    """Each schema has the expected number of fields."""
    assert len(schema.fields) == expected_count, (
        f"Expected {expected_count} fields, got {len(schema.fields)}: "
        f"{[f.name for f in schema.fields]}"
    )


# ── Field-name tests ─────────────────────────────────────────────────────

def test_trade_record_field_names():
    names = [f.name for f in TRADE_RECORD_SCHEMA.fields]
    assert "trade_id" in names
    assert "source_system" in names
    assert "notional_amount" in names
    assert "notional_amount_gbp" in names
    assert "market_value_gbp" in names
    assert "asset_class" in names
    assert "batch_id" in names
    assert "load_timestamp" in names


def test_calypso_raw_field_names():
    names = [f.name for f in TRADE_CALYPSO_RAW_SCHEMA.fields]
    assert "trade_ref" in names
    assert "book_id" in names
    assert "raw_payload" in names


def test_murex_raw_field_names():
    names = [f.name for f in TRADE_MUREX_RAW_SCHEMA.fields]
    for field in ["mx_trade_id", "mx_book", "mx_desk", "mx_nominal", "mx_nominal_ccy"]:
        assert field in names, f"Missing field: {field}"


def test_summit_raw_field_names():
    names = [f.name for f in TRADE_SUMMIT_RAW_SCHEMA.fields]
    for field in ["smt_deal_no", "smt_book", "smt_desk", "smt_notional", "smt_notional_ccy"]:
        assert field in names, f"Missing field: {field}"


def test_position_enriched_field_names():
    names = [f.name for f in POSITION_ENRICHED_SCHEMA.fields]
    for field in ["market_value_gbp", "unrealised_pnl_gbp", "fx_rate_to_gbp",
                   "current_price", "dv01", "cs01"]:
        assert field in names, f"Missing field: {field}"


def test_counterparty_conformed_field_names():
    names = [f.name for f in COUNTERPARTY_CONFORMED_SCHEMA.fields]
    for field in ["counterparty_id", "lei_code", "region", "regulatory_class",
                   "rating_sp", "rating_moodys", "rating_fitch", "is_current"]:
        assert field in names, f"Missing field: {field}"


def test_eod_price_field_names():
    names = [f.name for f in EOD_PRICE_SCHEMA.fields]
    for field in ["instrument_id", "close_price", "price_status", "stale_flag"]:
        assert field in names, f"Missing field: {field}"


# ── Field-type tests ─────────────────────────────────────────────────────

def test_trade_record_field_types():
    field_map = {f.name: f.dataType for f in TRADE_RECORD_SCHEMA.fields}
    assert isinstance(field_map["notional_amount"], DecimalType)
    assert isinstance(field_map["trade_price"], DecimalType)
    assert isinstance(field_map["trade_id"], StringType)
    assert isinstance(field_map["business_date"], StringType)


def test_position_aggregated_field_types():
    field_map = {f.name: f.dataType for f in POSITION_AGGREGATED_SCHEMA.fields}
    assert isinstance(field_map["total_market_value_gbp"], DecimalType)
    assert isinstance(field_map["total_delta"], DecimalType)
    assert isinstance(field_map["position_count"], StringType)


def test_fx_rate_field_types():
    field_map = {f.name: f.dataType for f in FX_RATE_SCHEMA.fields}
    assert isinstance(field_map["spot_rate"], DecimalType)
    assert isinstance(field_map["base_ccy"], StringType)
