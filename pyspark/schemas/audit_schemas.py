"""PySpark StructType schemas from dml/audit_record.dml.

Record types:
  - batch_control_t: Batch execution tracking
  - data_quality_log_t: Quality check results
  - data_lineage_t: Transformation lineage
  - reconciliation_t: Cross-system comparisons
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

batch_control_t = StructType([
    StructField("batch_id", StringType(), True),
    StructField("batch_name", StringType(), True),
    StructField("batch_type", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("start_ts", TimestampType(), True),
    StructField("end_ts", TimestampType(), True),
    StructField("status", StringType(), True),
    StructField("rows_processed", StringType(), True),
    StructField("rows_rejected", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("created_by", StringType(), True),
    StructField("created_ts", TimestampType(), True),
])

data_quality_log_t = StructType([
    StructField("batch_id", StringType(), True),
    StructField("check_name", StringType(), True),
    StructField("check_type", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("target_database", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("expected_count", StringType(), True),
    StructField("actual_count", StringType(), True),
    StructField("threshold_pct", DecimalType(25, 6), True),
    StructField("variance_pct", DecimalType(25, 6), True),
    StructField("status", StringType(), True),
    StructField("detail_message", StringType(), True),
    StructField("created_ts", TimestampType(), True),
])

data_lineage_t = StructType([
    StructField("batch_id", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("source_database", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("target_database", StringType(), True),
    StructField("transformation_name", StringType(), True),
    StructField("etl_graph_name", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("source_row_count", StringType(), True),
    StructField("target_row_count", StringType(), True),
    StructField("rejected_row_count", StringType(), True),
    StructField("insert_count", StringType(), True),
    StructField("update_count", StringType(), True),
    StructField("delete_count", StringType(), True),
    StructField("duration_seconds", StringType(), True),
    StructField("status", StringType(), True),
    StructField("error_details", StringType(), True),
    StructField("created_ts", TimestampType(), True),
])

reconciliation_t = StructType([
    StructField("recon_name", StringType(), True),
    StructField("recon_type", StringType(), True),
    StructField("business_date", DateType(), True),
    StructField("source_system", StringType(), True),
    StructField("target_system", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("metric_name", StringType(), True),
    StructField("source_value", DecimalType(25, 6), True),
    StructField("target_value", DecimalType(25, 6), True),
    StructField("difference", DecimalType(25, 6), True),
    StructField("tolerance_abs", DecimalType(25, 6), True),
    StructField("tolerance_pct", DecimalType(25, 6), True),
    StructField("status", StringType(), True),
    StructField("break_category", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("created_ts", TimestampType(), True),
])
