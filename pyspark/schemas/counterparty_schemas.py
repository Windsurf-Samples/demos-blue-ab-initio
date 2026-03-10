"""PySpark StructType schemas from dml/counterparty_record.dml.

Record types:
  - counterparty_raw_t: Multi-source raw format
  - counterparty_conformed_t: Conformed with Golden Source Resolution (32 fields)
  - counterparty_hierarchy_t: Parent-child relationships
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

counterparty_raw_t = StructType([
    StructField("feed_id", StringType(), True),
    StructField("feed_timestamp", StringType(), True),
    StructField("cpty_source_id", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("cpty_legal_name", StringType(), True),
    StructField("cpty_short_name", StringType(), True),
    StructField("cpty_type", StringType(), True),
    StructField("cpty_lei", StringType(), True),
    StructField("cpty_country", StringType(), True),
    StructField("cpty_sector", StringType(), True),
    StructField("cpty_industry", StringType(), True),
    StructField("cpty_rating_sp", StringType(), True),
    StructField("cpty_rating_moodys", StringType(), True),
    StructField("cpty_rating_fitch", StringType(), True),
    StructField("cpty_internal_rating", StringType(), True),
    StructField("cpty_netting_agreement", StringType(), True),
    StructField("cpty_csa_flag", StringType(), True),
    StructField("cpty_ccp_flag", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

counterparty_conformed_t = StructType([
    StructField("counterparty_id", StringType(), True),
    StructField("legal_name", StringType(), True),
    StructField("short_name", StringType(), True),
    StructField("counterparty_type", StringType(), True),
    StructField("lei_code", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("country_name", StringType(), True),
    StructField("region", StringType(), True),
    StructField("sector", StringType(), True),
    StructField("industry_group", StringType(), True),
    StructField("parent_cpty_id", StringType(), True),
    StructField("ultimate_parent_id", StringType(), True),
    StructField("rating_sp", StringType(), True),
    StructField("rating_moodys", StringType(), True),
    StructField("rating_fitch", StringType(), True),
    StructField("internal_rating", StringType(), True),
    StructField("pd_1y", DecimalType(25, 6), True),
    StructField("lgd_pct", DecimalType(25, 6), True),
    StructField("netting_eligible", StringType(), True),
    StructField("csa_flag", StringType(), True),
    StructField("ccp_member_flag", StringType(), True),
    StructField("is_internal", StringType(), True),
    StructField("regulatory_class", StringType(), True),
    StructField("basel_asset_class", StringType(), True),
    StructField("kyc_status", StringType(), True),
    StructField("kyc_review_date", DateType(), True),
    StructField("status", StringType(), True),
    StructField("valid_from_date", DateType(), True),
    StructField("valid_to_date", DateType(), True),
    StructField("is_current", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])

counterparty_hierarchy_t = StructType([
    StructField("child_cpty_id", StringType(), True),
    StructField("parent_cpty_id", StringType(), True),
    StructField("ultimate_parent_id", StringType(), True),
    StructField("hierarchy_level", StringType(), True),
    StructField("ownership_pct", DecimalType(25, 6), True),
    StructField("relationship_type", StringType(), True),
    StructField("effective_date", DateType(), True),
    StructField("expiry_date", DateType(), True),
    StructField("is_current", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("load_timestamp", TimestampType(), True),
])
