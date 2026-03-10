"""Market data load to Teradata EDW.

Migrated from mp/load/ld_market_data_tdw.mp (142 lines).

Logic:
  - Load 4 types to separate tables with pre-SQL DELETE:
    - EOD prices  -> GMRD_CORE_DB.MKT_EOD_PRICES
    - FX rates    -> GMRD_CORE_DB.MKT_FX_RATES
    - Yield curves -> GMRD_CORE_DB.MKT_YIELD_CURVES
    - Vol surfaces -> GMRD_CORE_DB.MKT_VOL_SURFACES
  - Post-load: call MCR_LOAD_AUDIT macro (lines 127-138)
"""

import logging
import sys
from typing import Any, Dict

from pyspark.sql import SparkSession

from schemas.market_data_schemas import (
    eod_price_t,
    fx_rate_t,
    vol_surface_t,
    yield_curve_t,
)
from utils.config_loader import load_config
from utils.jdbc_utils import execute_sql, jdbc_write
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


# Map of data type -> (file pattern, target table, schema)
LOAD_CONFIG = {
    "eod_prices": {
        "file_pattern": "validated_prices_{date}.dat",
        "table": "GMRD_CORE_DB.MKT_EOD_PRICES",
        "schema": eod_price_t,
    },
    "fx_rates": {
        "file_pattern": "fx_rates_{date}.dat",
        "table": "GMRD_CORE_DB.MKT_FX_RATES",
        "schema": fx_rate_t,
    },
    "yield_curves": {
        "file_pattern": "yield_curves_{date}.dat",
        "table": "GMRD_CORE_DB.MKT_YIELD_CURVES",
        "schema": yield_curve_t,
    },
    "vol_surfaces": {
        "file_pattern": "vol_surfaces_{date}.dat",
        "table": "GMRD_CORE_DB.MKT_VOL_SURFACES",
        "schema": vol_surface_t,
    },
}


def load_market_data(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> None:
    """Load all market data types to Teradata."""
    extract_dir = config["directories"]["extract"]
    output_dir = config["directories"]["output"]
    macro_name = config["stored_procedures"]["load_audit_macro"]
    batch_size = config["processing"].get("batch_size", 50000)

    for data_type, lc in LOAD_CONFIG.items():
        file_pattern = lc["file_pattern"].format(date=business_date)
        table_name = lc["table"]
        schema = lc["schema"]

        # Try output dir first (validated prices), then extract dir
        file_path = f"{output_dir}/{file_pattern}"
        alt_path = f"{extract_dir}/{file_pattern}"

        logger.info("Loading %s to %s", data_type, table_name)

        try:
            df = spark.read.csv(
                file_path, sep="|", header=True, schema=schema,
            )
        except Exception:
            try:
                df = spark.read.csv(
                    alt_path, sep="|", header=True, schema=schema,
                )
            except Exception:
                logger.warning("No %s file found for %s, skipping", data_type, business_date)
                continue

        # Pre-SQL DELETE for idempotent reload
        delete_sql = (
            f"DELETE FROM {table_name} "
            f"WHERE BATCH_ID = '{batch_id}'"
        )
        logger.info("Executing pre-SQL: %s", delete_sql)
        execute_sql("teradata", config, delete_sql)

        # Write to target
        row_count = df.count()
        logger.info("Writing %d %s records to %s", row_count, data_type, table_name)
        jdbc_write(df, "teradata", config, table_name, batch_size=batch_size)

    # Post-load: call audit macro (lines 127-138)
    macro_call = (
        f"EXEC {macro_name}("
        f"'{batch_id}', 'MARKET_DATA', '{business_date}')"
    )
    logger.info("Calling audit macro: %s", macro_call)
    execute_sql("teradata", config, macro_call)

    logger.info("Market data load complete for batch %s", batch_id)


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(environment, app_name="ld-market-data-tdw", config=config)

    try:
        load_market_data(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
