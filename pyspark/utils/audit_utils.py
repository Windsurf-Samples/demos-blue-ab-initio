"""Batch control, data lineage, and data quality logging utilities.

Provides helper functions to write audit records to
``GMRD_CORE_DB.AUD_*`` tables, preserving the ``batch_id``
linkage pattern used throughout the GMRD ETL platform.
"""

import logging
from datetime import datetime
from typing import Any, Dict, Optional

from pyspark.sql import Row, SparkSession

from utils.jdbc_utils import execute_sql, jdbc_write

logger = logging.getLogger(__name__)


def generate_batch_id(prefix: str = "EOD") -> str:
    """Generate a timestamp-based batch ID.

    Parameters
    ----------
    prefix:
        ``EOD`` for daily batch, ``INTRA`` for intraday refresh.
    """
    ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{prefix}_{ts}"


def log_batch_start(
    spark: SparkSession,
    config: Dict[str, Any],
    batch_id: str,
    batch_name: str,
    batch_type: str,
    business_date: str,
    source_system: str = "ALL",
) -> None:
    """Insert a ``RUNNING`` entry into ``AUD_BATCH_CONTROL``."""
    table = config["tables"]["audit"]["batch_control"]
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    row = Row(
        batch_id=batch_id,
        batch_name=batch_name,
        batch_type=batch_type,
        source_system=source_system,
        business_date=business_date,
        start_ts=now,
        end_ts=None,
        status="RUNNING",
        rows_processed="0",
        rows_rejected="0",
        error_message=None,
        created_by="pyspark-etl",
        created_ts=now,
    )
    df = spark.createDataFrame([row])
    jdbc_write(df, "teradata", config, table)
    logger.info("Batch %s started (%s)", batch_id, batch_name)


def log_batch_end(
    config: Dict[str, Any],
    batch_id: str,
    status: str,
    rows_processed: int = 0,
    rows_rejected: int = 0,
    error_message: Optional[str] = None,
) -> None:
    """Update the ``AUD_BATCH_CONTROL`` entry to final status."""
    table = config["tables"]["audit"]["batch_control"]
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    err = (error_message or "")[:500]
    sql = (
        f"UPDATE {table} SET "
        f"STATUS = '{status}', "
        f"END_TS = TIMESTAMP '{now}', "
        f"ROWS_PROCESSED = '{rows_processed}', "
        f"ROWS_REJECTED = '{rows_rejected}', "
        f"ERROR_MESSAGE = '{err}' "
        f"WHERE BATCH_ID = '{batch_id}'"
    )
    execute_sql("teradata", config, sql)
    logger.info("Batch %s finished with status %s", batch_id, status)


def log_data_lineage(
    spark: SparkSession,
    config: Dict[str, Any],
    batch_id: str,
    business_date: str,
    source_table: str,
    source_database: str,
    target_table: str,
    target_database: str,
    transformation_name: str,
    etl_graph_name: str,
    source_row_count: int,
    target_row_count: int,
    rejected_row_count: int = 0,
    insert_count: int = 0,
    update_count: int = 0,
    delete_count: int = 0,
    duration_seconds: int = 0,
    status: str = "COMPLETED",
    error_details: Optional[str] = None,
) -> None:
    """Write a lineage record to ``AUD_DATA_LINEAGE``."""
    table = config["tables"]["audit"]["data_lineage"]
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    row = Row(
        batch_id=batch_id,
        source_table=source_table,
        source_database=source_database,
        target_table=target_table,
        target_database=target_database,
        transformation_name=transformation_name,
        etl_graph_name=etl_graph_name,
        business_date=business_date,
        source_row_count=str(source_row_count),
        target_row_count=str(target_row_count),
        rejected_row_count=str(rejected_row_count),
        insert_count=str(insert_count),
        update_count=str(update_count),
        delete_count=str(delete_count),
        duration_seconds=str(duration_seconds),
        status=status,
        error_details=error_details,
        created_ts=now,
    )
    df = spark.createDataFrame([row])
    jdbc_write(df, "teradata", config, table)


def log_data_quality(
    spark: SparkSession,
    config: Dict[str, Any],
    batch_id: str,
    business_date: str,
    check_name: str,
    check_type: str,
    target_table: str,
    target_database: str,
    expected_count: int,
    actual_count: int,
    threshold_pct: float,
    status: str,
    detail_message: Optional[str] = None,
) -> None:
    """Write a quality check record to ``AUD_DATA_QUALITY_LOG``."""
    table = config["tables"]["audit"]["data_quality_log"]
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    variance = (
        abs(expected_count - actual_count) / expected_count * 100
        if expected_count > 0
        else 0.0
    )
    row = Row(
        batch_id=batch_id,
        check_name=check_name,
        check_type=check_type,
        target_table=target_table,
        target_database=target_database,
        business_date=business_date,
        expected_count=str(expected_count),
        actual_count=str(actual_count),
        threshold_pct=threshold_pct,
        variance_pct=round(variance, 4),
        status=status,
        detail_message=detail_message,
        created_ts=now,
    )
    df = spark.createDataFrame([row])
    jdbc_write(df, "teradata", config, table)
