"""Counterparty hierarchy transform.

Migrated from mp/transform/txfm_counterparty_hierarchy.mp (137 lines).

Logic:
  - Read raw counterparties + hierarchy reference file
  - Deduplicate by LEI with source priority CALYPSO > MUREX > SUMMIT
    (alphabetical sort on source_system, row_number == 1)
  - If LEI blank, fallback to source_id + "_" + source_system
  - Merge ratings: take best available from any source
  - Conform to canonical model: derive region, regulatory_class
  - Join hierarchy data on counterparty_id = child_cpty_id
"""

import logging
import sys
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.window import Window

from schemas.counterparty_schemas import (
    counterparty_hierarchy_t,
    counterparty_raw_t,
)
from utils.config_loader import load_config
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


# ── Region derivation ──────────────────────────────────────────────────────

EMEA_COUNTRIES = {
    "GB", "DE", "FR", "IT", "ES", "NL", "BE", "CH", "IE", "LU",
    "AT", "SE", "NO", "DK", "FI", "PT",
}
AMERICAS_COUNTRIES = {"US", "CA", "MX", "BR", "AR", "CL", "CO"}
APAC_COUNTRIES = {
    "JP", "CN", "HK", "SG", "AU", "NZ", "KR", "IN", "TW", "TH",
    "MY", "ID", "PH",
}


def _derive_region() -> F.Column:
    """Derive region from country_code."""
    col = F.upper(F.col("cpty_country"))
    return (
        F.when(col.isin(*EMEA_COUNTRIES), F.lit("EMEA"))
        .when(col.isin(*AMERICAS_COUNTRIES), F.lit("AMERICAS"))
        .when(col.isin(*APAC_COUNTRIES), F.lit("APAC"))
        .otherwise(F.lit("OTHER"))
    )


def _derive_regulatory_class() -> F.Column:
    """Derive regulatory_class from cpty_type."""
    col = F.upper(F.col("cpty_type"))
    return (
        F.when(col.rlike("SOVEREIGN|CENTRAL_BANK"), F.lit("SOVEREIGN"))
        .when(col.rlike("BANK|INSTITUTION"), F.lit("INSTITUTION"))
        .when(col.rlike("CORPORATE"), F.lit("CORPORATE"))
        .otherwise(F.lit("RETAIL"))
    )


# ── Deduplication ──────────────────────────────────────────────────────────

def deduplicate_by_lei(df: DataFrame) -> DataFrame:
    """Deduplicate counterparties by LEI.

    Source priority: CALYPSO > MUREX > SUMMIT (alphabetical sort).
    Uses Window.partitionBy("cpty_lei").orderBy("source_system") and
    row_number() == 1.

    If LEI blank, fallback to source_id + "_" + source_system.
    """
    # Assign counterparty_id: LEI if available, else fallback
    df = df.withColumn(
        "counterparty_id",
        F.when(
            F.col("cpty_lei").isNotNull() & (F.trim(F.col("cpty_lei")) != ""),
            F.col("cpty_lei"),
        ).otherwise(
            F.concat(F.col("cpty_source_id"), F.lit("_"), F.col("source_system"))
        ),
    )

    # Dedup window: partition by counterparty_id, order by source_system (alphabetical)
    w = Window.partitionBy("counterparty_id").orderBy("source_system")
    df = df.withColumn("_rn", F.row_number().over(w))
    df_deduped = df.filter(F.col("_rn") == 1).drop("_rn")

    return df_deduped


# ── Rating merge ───────────────────────────────────────────────────────────

def merge_ratings(df_raw: DataFrame) -> DataFrame:
    """Merge ratings: take best available from any source for SP/Moodys/Fitch.

    Uses first non-null across all source records for each counterparty_id.
    """
    df_raw = df_raw.withColumn(
        "counterparty_id",
        F.when(
            F.col("cpty_lei").isNotNull() & (F.trim(F.col("cpty_lei")) != ""),
            F.col("cpty_lei"),
        ).otherwise(
            F.concat(F.col("cpty_source_id"), F.lit("_"), F.col("source_system"))
        ),
    )

    return df_raw.groupBy("counterparty_id").agg(
        F.first(F.col("cpty_rating_sp"), ignorenulls=True).alias("best_rating_sp"),
        F.first(F.col("cpty_rating_moodys"), ignorenulls=True).alias("best_rating_moodys"),
        F.first(F.col("cpty_rating_fitch"), ignorenulls=True).alias("best_rating_fitch"),
        F.first(F.col("cpty_internal_rating"), ignorenulls=True).alias("best_internal_rating"),
    )


# ── Conform to canonical model ─────────────────────────────────────────────

def conform_counterparty(
    df_deduped: DataFrame,
    df_ratings: DataFrame,
    business_date: str,
    batch_id: str,
) -> DataFrame:
    """Build the conformed counterparty DataFrame."""
    df = df_deduped.join(df_ratings, "counterparty_id", "left")

    df = df.select(
        F.col("counterparty_id"),
        F.col("cpty_legal_name").alias("legal_name"),
        F.col("cpty_short_name").alias("short_name"),
        F.col("cpty_type").alias("counterparty_type"),
        F.col("cpty_lei").alias("lei_code"),
        F.col("cpty_country").alias("country_code"),
        F.lit(None).cast("string").alias("country_name"),
        _derive_region().alias("region"),
        F.col("cpty_sector").alias("sector"),
        F.col("cpty_industry").alias("industry_group"),
        F.lit(None).cast("string").alias("parent_cpty_id"),
        F.lit(None).cast("string").alias("ultimate_parent_id"),
        F.coalesce(F.col("best_rating_sp"), F.col("cpty_rating_sp")).alias("rating_sp"),
        F.coalesce(F.col("best_rating_moodys"), F.col("cpty_rating_moodys")).alias("rating_moodys"),
        F.coalesce(F.col("best_rating_fitch"), F.col("cpty_rating_fitch")).alias("rating_fitch"),
        F.coalesce(F.col("best_internal_rating"), F.col("cpty_internal_rating")).alias("internal_rating"),
        F.lit(None).cast("decimal(25,6)").alias("pd_1y"),
        F.lit(None).cast("decimal(25,6)").alias("lgd_pct"),
        F.col("cpty_netting_agreement").alias("netting_eligible"),
        F.col("cpty_csa_flag").alias("csa_flag"),
        F.col("cpty_ccp_flag").alias("ccp_member_flag"),
        F.lit("N").alias("is_internal"),
        _derive_regulatory_class().alias("regulatory_class"),
        F.lit(None).cast("string").alias("basel_asset_class"),
        F.lit(None).cast("string").alias("kyc_status"),
        F.lit(None).cast("date").alias("kyc_review_date"),
        F.lit("ACTIVE").alias("status"),
        F.to_date(F.lit(business_date)).alias("valid_from_date"),
        F.to_date(F.lit("9999-12-31")).alias("valid_to_date"),
        F.lit("1").alias("is_current"),
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("load_timestamp"),
    )
    return df


# ── Join hierarchy ─────────────────────────────────────────────────────────

def join_hierarchy(df_conformed: DataFrame, df_hier: DataFrame) -> DataFrame:
    """Join hierarchy data on counterparty_id = child_cpty_id (lines 115-126)."""
    df_hier_selected = df_hier.select(
        F.col("child_cpty_id"),
        F.col("parent_cpty_id").alias("hier_parent_cpty_id"),
        F.col("ultimate_parent_id").alias("hier_ultimate_parent_id"),
    )

    df = df_conformed.join(
        df_hier_selected,
        df_conformed["counterparty_id"] == df_hier_selected["child_cpty_id"],
        "left",
    )

    df = df.withColumn(
        "parent_cpty_id",
        F.coalesce(F.col("hier_parent_cpty_id"), F.col("parent_cpty_id")),
    ).withColumn(
        "ultimate_parent_id",
        F.coalesce(F.col("hier_ultimate_parent_id"), F.col("ultimate_parent_id")),
    ).drop("child_cpty_id", "hier_parent_cpty_id", "hier_ultimate_parent_id")

    return df


# ── Main orchestrator ───────────────────────────────────────────────────────

def run_counterparty_hierarchy(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> str:
    """Execute the counterparty hierarchy pipeline.

    Returns the output file path.
    """
    extract_dir = config["directories"]["extract"]
    output_dir = config["directories"]["output"]
    hierarchy_file = config["directories"]["hierarchy_file"]
    output_path = f"{output_dir}/conformed_counterparties_{business_date}.dat"

    # Read raw counterparties
    df_raw = spark.read.csv(
        f"{extract_dir}/counterparty_all_{business_date}.dat",
        sep="|", header=True, schema=counterparty_raw_t,
    )

    # Read hierarchy reference
    try:
        df_hier = spark.read.csv(
            hierarchy_file,
            sep="|", header=True, schema=counterparty_hierarchy_t,
        )
    except Exception:
        logger.warning("Hierarchy file not found: %s", hierarchy_file)
        df_hier = spark.createDataFrame([], schema=counterparty_hierarchy_t)

    # Dedup
    df_deduped = deduplicate_by_lei(df_raw)

    # Merge ratings
    df_ratings = merge_ratings(df_raw)

    # Conform
    df_conformed = conform_counterparty(df_deduped, df_ratings, business_date, batch_id)

    # Join hierarchy
    df_final = join_hierarchy(df_conformed, df_hier)

    df_final.write.csv(
        output_path, sep="|", header=True, mode="overwrite",
    )

    row_count = df_final.count()
    logger.info("Conformed %d counterparties, output: %s", row_count, output_path)
    return output_path


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="txfm-counterparty-hierarchy", config=config,
    )

    try:
        run_counterparty_hierarchy(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
