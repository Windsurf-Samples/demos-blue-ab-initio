"""Position load to Teradata EDW.

Migrated from mp/load/ld_positions_tdw.mp (86 lines).

Logic:
  - Pre-clean DELETE via JDBC (lines 39-43)
  - Write enriched positions to GMRD_STG_DB.STG_POSITIONS_RAW via JDBC
  - Call SP_DAILY_POSITION_SNAPSHOT stored procedure (lines 61-73)
  - Archive source file
"""

import logging
import sys
from typing import Any, Dict

from pyspark.sql import SparkSession

from schemas.position_schemas import position_enriched_t
from utils.config_loader import load_config
from utils.jdbc_utils import execute_sql, jdbc_write
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)

TARGET_TABLE = "GMRD_STG_DB.STG_POSITIONS_RAW"


def load_positions(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> None:
    """Load enriched positions to Teradata staging."""
    input_dir = config["directories"]["input"]
    input_path = f"{input_dir}/enriched_positions_{business_date}.dat"
    sp_name = config["stored_procedures"]["position_snapshot"]
    batch_size = config["processing"].get("batch_size", 50000)

    logger.info("Loading positions from %s", input_path)

    # Pre-clean DELETE (lines 39-43)
    delete_sql = (
        f"DELETE FROM {TARGET_TABLE} "
        f"WHERE BATCH_ID = '{batch_id}'"
    )
    logger.info("Executing pre-SQL: %s", delete_sql)
    execute_sql("teradata", config, delete_sql)

    # Read enriched positions
    df = spark.read.csv(
        input_path, sep="|", header=True, schema=position_enriched_t,
    )

    # Write to staging
    row_count = df.count()
    logger.info("Writing %d positions to %s", row_count, TARGET_TABLE)
    jdbc_write(df, "teradata", config, TARGET_TABLE, batch_size=batch_size)

    # Call stored procedure (lines 61-73)
    sp_call = f"CALL {sp_name}('{batch_id}', '{business_date}')"
    logger.info("Calling stored procedure: %s", sp_call)
    execute_sql("teradata", config, sp_call)

    logger.info("Position load complete for batch %s", batch_id)


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(environment, app_name="ld-positions-tdw", config=config)

    try:
        load_positions(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
