"""Counterparty load to Teradata EDW with SCD Type 2 logic.

Migrated from mp/load/ld_counterparty_tdw.mp (141 lines).

Logic:
  - Read incoming conformed counterparties from file
  - Read current from GMRD_CORE_DB.CTR_COUNTERPARTIES WHERE IS_CURRENT=1
  - Full outer join on counterparty_id (lines 60-86)
  - Change detection: compare key fields
  - Close old versions: UPDATE IS_CURRENT=0, VALID_TO_DATE = business_date - 1
  - Insert new/updated records
  - Write MISSING records to log file
"""

import logging
import sys
from datetime import datetime, timedelta
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from schemas.counterparty_schemas import counterparty_conformed_t
from utils.config_loader import load_config
from utils.jdbc_utils import execute_sql, jdbc_read, jdbc_write
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)

TARGET_TABLE = "GMRD_CORE_DB.CTR_COUNTERPARTIES"

# Fields used for change detection (lines 60-86)
CHANGE_DETECT_FIELDS = [
    "legal_name",
    "rating_sp",
    "rating_moodys",
    "internal_rating",
    "country_code",
    "csa_flag",
    "ccp_member_flag",
    "regulatory_class",
]


def _detect_changes(
    df_incoming: DataFrame,
    df_current: DataFrame,
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """Full outer join and classify as INSERT/UPDATE/UNCHANGED/MISSING.

    Returns (df_insert, df_update, df_unchanged, df_missing).
    """
    inc = df_incoming.alias("inc")
    cur = df_current.alias("cur")

    df_joined = inc.join(
        cur,
        F.col("inc.counterparty_id") == F.col("cur.counterparty_id"),
        "full_outer",
    )

    # Build change detection expression
    change_expr = F.lit(False)
    for field in CHANGE_DETECT_FIELDS:
        change_expr = change_expr | (
            F.coalesce(F.col(f"inc.{field}"), F.lit(""))
            != F.coalesce(F.col(f"cur.{field}"), F.lit(""))
        )

    df_joined = df_joined.withColumn("has_change", change_expr)

    # Classify
    df_joined = df_joined.withColumn(
        "scd_action",
        F.when(F.col("cur.counterparty_id").isNull(), F.lit("INSERT"))
        .when(F.col("inc.counterparty_id").isNull(), F.lit("MISSING"))
        .when(F.col("has_change"), F.lit("UPDATE"))
        .otherwise(F.lit("UNCHANGED")),
    )

    # Split into action DataFrames using incoming columns
    inc_cols = [F.col(f"inc.{f.name}").alias(f.name) for f in counterparty_conformed_t.fields]

    df_insert = df_joined.filter(F.col("scd_action") == "INSERT").select(*inc_cols)
    df_update = df_joined.filter(F.col("scd_action") == "UPDATE").select(*inc_cols)

    # For UNCHANGED, just need IDs
    df_unchanged = df_joined.filter(F.col("scd_action") == "UNCHANGED")

    # For MISSING, use current table columns
    cur_cols = [F.col(f"cur.{f.name}").alias(f.name) for f in counterparty_conformed_t.fields]
    df_missing = df_joined.filter(F.col("scd_action") == "MISSING").select(*cur_cols)

    return df_insert, df_update, df_unchanged, df_missing


def load_counterparties(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> None:
    """Load counterparties to Teradata with SCD Type 2."""
    input_dir = config["directories"]["input"]
    reject_dir = config["directories"]["reject"]
    input_path = f"{input_dir}/conformed_counterparties_{business_date}.dat"
    missing_log_path = f"{reject_dir}/missing_counterparties_{business_date}.dat"
    batch_size = config["processing"].get("batch_size", 50000)

    logger.info("Loading counterparties from %s", input_path)

    # Read incoming conformed counterparties
    df_incoming = spark.read.csv(
        input_path, sep="|", header=True, schema=counterparty_conformed_t,
    )

    # Read current from Teradata WHERE IS_CURRENT=1
    current_query = (
        f"(SELECT * FROM {TARGET_TABLE} WHERE IS_CURRENT = '1') t"
    )
    df_current = jdbc_read(spark, "teradata", config, current_query)

    # Detect changes
    df_insert, df_update, df_unchanged, df_missing = _detect_changes(
        df_incoming, df_current,
    )

    insert_count = df_insert.count()
    update_count = df_update.count()
    missing_count = df_missing.count()

    logger.info(
        "SCD2 results: %d inserts, %d updates, %d missing",
        insert_count, update_count, missing_count,
    )

    # Close old versions for UPDATE records (lines 107-118)
    if update_count > 0:
        prev_date = (
            datetime.strptime(business_date, "%Y-%m-%d") - timedelta(days=1)
        ).strftime("%Y-%m-%d")

        update_ids = [
            row["counterparty_id"]
            for row in df_update.select("counterparty_id").collect()
        ]

        # Batch the UPDATE SQL
        for i in range(0, len(update_ids), 100):
            batch_ids = update_ids[i : i + 100]
            id_list = ",".join(f"'{cid}'" for cid in batch_ids)
            close_sql = (
                f"UPDATE {TARGET_TABLE} SET "
                f"IS_CURRENT = '0', "
                f"VALID_TO_DATE = DATE '{prev_date}' "
                f"WHERE COUNTERPARTY_ID IN ({id_list}) "
                f"AND IS_CURRENT = '1'"
            )
            execute_sql("teradata", config, close_sql)

    # Insert new and updated records
    df_to_insert = df_insert.unionByName(df_update)
    if df_to_insert.count() > 0:
        jdbc_write(
            df_to_insert, "teradata", config, TARGET_TABLE,
            batch_size=batch_size,
        )

    # Write MISSING records to log file for investigation
    if missing_count > 0:
        df_missing.write.csv(
            missing_log_path, sep="|", header=True, mode="overwrite",
        )
        logger.warning(
            "%d MISSING counterparties written to %s",
            missing_count, missing_log_path,
        )

    logger.info("Counterparty load complete for batch %s", batch_id)


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="ld-counterparty-tdw", config=config,
    )

    try:
        load_counterparties(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
