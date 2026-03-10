"""Trade load to Teradata EDW.

Migrated from mp/load/ld_trades_tdw.mp (180 lines).

Logic:
  - Read enriched trades file
  - Split by source_system (CALYPSO/MUREX/SUMMIT) using .filter()
  - For each split: pre-SQL DELETE, JDBC write to staging table
  - Post-load: call SP_TRADE_LIFECYCLE stored procedure per source
  - Archive: gzip the source file
"""

import gzip
import logging
import shutil
import sys
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from schemas.trade_schemas import trade_record_t
from utils.config_loader import load_config
from utils.jdbc_utils import execute_sql, jdbc_write
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)

# Target staging tables per source system
SOURCE_TABLE_MAP = {
    "CALYPSO": "GMRD_STG_DB.STG_TRADES_CALYPSO",
    "MUREX": "GMRD_STG_DB.STG_TRADES_MUREX",
    "SUMMIT": "GMRD_STG_DB.STG_TRADES_SUMMIT",
}


def _cast_columns(df: DataFrame) -> DataFrame:
    """Apply column type casts (lines 65-96 of .mp file)."""
    return (
        df
        .withColumn("notional_amount", F.col("notional_amount").cast("decimal(25,6)"))
        .withColumn("notional_amount_gbp", F.col("notional_amount_gbp").cast("decimal(25,6)"))
        .withColumn("settlement_amount", F.col("settlement_amount").cast("decimal(25,6)"))
        .withColumn("trade_price", F.col("trade_price").cast("decimal(18,8)"))
        .withColumn("market_value", F.col("market_value").cast("decimal(25,6)"))
        .withColumn("market_value_gbp", F.col("market_value_gbp").cast("decimal(25,6)"))
        .withColumn("strike_price", F.col("strike_price").cast("decimal(18,8)"))
        .withColumn("trade_date", F.to_date(F.col("trade_date")))
        .withColumn("settlement_date", F.to_date(F.col("settlement_date")))
        .withColumn("maturity_date", F.to_date(F.col("maturity_date")))
        .withColumn("effective_date", F.to_date(F.col("effective_date")))
        .withColumn("business_date", F.to_date(F.col("business_date")))
    )


def _archive_file(file_path: str) -> str:
    """Gzip the source file and return the archive path."""
    archive_path = f"{file_path}.gz"
    with open(file_path, "rb") as f_in:
        with gzip.open(archive_path, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
    logger.info("Archived %s -> %s", file_path, archive_path)
    return archive_path


def load_trades(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> None:
    """Load enriched trades to Teradata staging tables."""
    input_dir = config["directories"]["input"]
    input_path = f"{input_dir}/enriched_trades_{business_date}.dat"
    sp_name = config["stored_procedures"]["trade_lifecycle"]
    batch_size = config["processing"].get("batch_size", 50000)

    logger.info("Loading trades from %s", input_path)

    df = spark.read.csv(
        input_path, sep="|", header=True, schema=trade_record_t,
    )
    df = _cast_columns(df)

    for source_system, table_name in SOURCE_TABLE_MAP.items():
        df_split = df.filter(F.col("source_system") == source_system)
        row_count = df_split.count()

        if row_count == 0:
            logger.info("No %s trades to load", source_system)
            continue

        # Pre-SQL DELETE for idempotent reload
        delete_sql = (
            f"DELETE FROM {table_name} "
            f"WHERE BATCH_ID = '{batch_id}'"
        )
        logger.info("Executing pre-SQL: %s", delete_sql)
        execute_sql("teradata", config, delete_sql)

        # Write to staging
        logger.info("Writing %d %s trades to %s", row_count, source_system, table_name)
        jdbc_write(df_split, "teradata", config, table_name, batch_size=batch_size)

        # Post-load: call stored procedure (lines 141-167)
        sp_call = f"CALL {sp_name}('{source_system}', '{batch_id}', '{business_date}')"
        logger.info("Calling stored procedure: %s", sp_call)
        execute_sql("teradata", config, sp_call)

    logger.info("Trade load complete for batch %s", batch_id)


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(environment, app_name="ld-trades-tdw", config=config)

    try:
        load_trades(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
