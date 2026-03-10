"""Audit utility functions for batch tracking and lineage recording."""

from datetime import datetime
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from schemas.audit_schemas import (
    BATCH_CONTROL_SCHEMA,
    DATA_LINEAGE_SCHEMA,
)


def generate_batch_id(prefix: str = "BATCH") -> str:
    """Generate a batch identifier matching the ``BATCH_YYYYMMDD_HHMMSS`` pattern.

    This mirrors the convention used by ``scripts/run_daily_batch.ksh``.
    """
    return f"{prefix}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"


def create_batch_control_record(
    spark: SparkSession,
    batch_id: str,
    batch_name: str,
    batch_type: str = "EOD",
    source_system: str = "ALL",
    business_date: str = "",
    status: str = "RUNNING",
    rows_processed: str = "0",
    rows_rejected: str = "0",
    error_message: str = "",
    created_by: str = "pyspark",
) -> DataFrame:
    """Return a single-row DataFrame conforming to ``batch_control_t``."""
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    row = [(
        batch_id,
        batch_name,
        batch_type,
        source_system,
        business_date,
        now,       # start_ts
        "",        # end_ts
        status,
        rows_processed,
        rows_rejected,
        error_message,
        created_by,
        now,       # created_ts
    )]
    return spark.createDataFrame(row, schema=BATCH_CONTROL_SCHEMA)


def create_lineage_record(
    spark: SparkSession,
    batch_id: str,
    source_table: str,
    target_table: str,
    transformation_name: str,
    etl_graph_name: str,
    business_date: str,
    source_row_count: int,
    target_row_count: int,
    rejected_row_count: int = 0,
    duration_seconds: Optional[int] = None,
    status: str = "SUCCESS",
) -> DataFrame:
    """Return a single-row DataFrame conforming to ``data_lineage_t``."""
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    row = [(
        batch_id,
        source_table,
        "",              # source_database
        target_table,
        "",              # target_database
        transformation_name,
        etl_graph_name,
        business_date,
        str(source_row_count),
        str(target_row_count),
        str(rejected_row_count),
        str(target_row_count),  # insert_count
        "0",                    # update_count
        "0",                    # delete_count
        str(duration_seconds) if duration_seconds is not None else "",
        status,
        "",              # error_details
        now,             # created_ts
    )]
    return spark.createDataFrame(row, schema=DATA_LINEAGE_SCHEMA)


def log_record_counts(df: DataFrame, label: str) -> int:
    """Log and return the row count of *df*."""
    count = df.count()
    print(f"[AUDIT] {label}: {count} rows")
    return count
