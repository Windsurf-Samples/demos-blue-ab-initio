"""Audit schemas converted from dml/audit_record.dml."""

from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# batch_control_t  (13 fields)
# ---------------------------------------------------------------------------
BATCH_CONTROL_SCHEMA = StructType([
    StructField("batch_id", StringType(), True),
    StructField("batch_name", StringType(), True),
    StructField("batch_type", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("start_ts", StringType(), True),
    StructField("end_ts", StringType(), True),
    StructField("status", StringType(), True),
    StructField("rows_processed", StringType(), True),
    StructField("rows_rejected", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("created_by", StringType(), True),
    StructField("created_ts", StringType(), True),
])

# ---------------------------------------------------------------------------
# data_quality_log_t  (13 fields)
# ---------------------------------------------------------------------------
DATA_QUALITY_LOG_SCHEMA = StructType([
    StructField("batch_id", StringType(), True),
    StructField("check_name", StringType(), True),
    StructField("check_type", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("target_database", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("expected_count", StringType(), True),
    StructField("actual_count", StringType(), True),
    StructField("threshold_pct", DecimalType(18, 8), True),
    StructField("variance_pct", DecimalType(18, 8), True),
    StructField("status", StringType(), True),
    StructField("detail_message", StringType(), True),
    StructField("created_ts", StringType(), True),
])

# ---------------------------------------------------------------------------
# data_lineage_t  (17 fields)
# ---------------------------------------------------------------------------
DATA_LINEAGE_SCHEMA = StructType([
    StructField("batch_id", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("source_database", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("target_database", StringType(), True),
    StructField("transformation_name", StringType(), True),
    StructField("etl_graph_name", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("source_row_count", StringType(), True),
    StructField("target_row_count", StringType(), True),
    StructField("rejected_row_count", StringType(), True),
    StructField("insert_count", StringType(), True),
    StructField("update_count", StringType(), True),
    StructField("delete_count", StringType(), True),
    StructField("duration_seconds", StringType(), True),
    StructField("status", StringType(), True),
    StructField("error_details", StringType(), True),
    StructField("created_ts", StringType(), True),
])

# ---------------------------------------------------------------------------
# reconciliation_t  (17 fields)
# ---------------------------------------------------------------------------
RECONCILIATION_SCHEMA = StructType([
    StructField("recon_name", StringType(), True),
    StructField("recon_type", StringType(), True),
    StructField("business_date", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("target_system", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("metric_name", StringType(), True),
    StructField("source_value", DecimalType(25, 6), True),
    StructField("target_value", DecimalType(25, 6), True),
    StructField("difference", DecimalType(25, 6), True),
    StructField("tolerance_abs", DecimalType(25, 6), True),
    StructField("tolerance_pct", DecimalType(18, 8), True),
    StructField("status", StringType(), True),
    StructField("break_category", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("created_ts", StringType(), True),
])
