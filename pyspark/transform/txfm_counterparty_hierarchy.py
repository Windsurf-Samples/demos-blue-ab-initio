"""Counterparty golden source resolution and hierarchy building.

Migrated from: mp/transform/txfm_counterparty_hierarchy.mp

Deduplicates counterparty records using LEI as the golden key (Calypso wins
alphabetically), merges ratings, derives region and regulatory class, and
joins the corporate hierarchy reference data.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window


# ── Region derivation (lines 90-97) ──────────────────────────────────────

_EMEA_COUNTRIES = [
    "GB", "DE", "FR", "IT", "ES", "NL", "BE", "CH", "IE", "LU",
    "AT", "SE", "NO", "DK", "FI", "PT",
]
_AMERICAS_COUNTRIES = ["US", "CA", "MX", "BR", "AR", "CL", "CO"]
_APAC_COUNTRIES = [
    "JP", "CN", "HK", "SG", "AU", "NZ", "KR", "IN", "TW", "TH",
    "MY", "ID", "PH",
]


def _derive_region() -> F.Column:
    return (
        F.when(F.col("cpty_country").isin(_EMEA_COUNTRIES), F.lit("EMEA"))
        .when(F.col("cpty_country").isin(_AMERICAS_COUNTRIES), F.lit("AMERICAS"))
        .when(F.col("cpty_country").isin(_APAC_COUNTRIES), F.lit("APAC"))
        .otherwise(F.lit("OTHER"))
    )


# ── Regulatory class derivation (lines 99-108 of .mp, enhanced per spec) ─

def _derive_regulatory_class() -> F.Column:
    return (
        F.when(F.col("cpty_type").isin("BANK", "BROKER_DEALER"), F.lit("FINANCIAL_INSTITUTION"))
        .when(F.col("cpty_type").isin("INSURANCE", "PENSION_FUND", "ASSET_MANAGER"), F.lit("BUY_SIDE"))
        .when(F.col("cpty_type") == "CORPORATE", F.lit("NON_FINANCIAL"))
        .when(F.col("cpty_type").isin("SOVEREIGN", "CENTRAL_BANK", "SUPRANATIONAL"), F.lit("SOVEREIGN"))
        .when(F.col("cpty_type") == "CCP", F.lit("CCP"))
        .otherwise(F.lit("OTHER"))
    )


# ── Deduplicate counterparties ────────────────────────────────────────────

def deduplicate_counterparties(df_raw: DataFrame) -> DataFrame:
    """Deduplicate counterparties by LEI with source priority CALYPSO < MUREX < SUMMIT.

    Reference: txfm_counterparty_hierarchy.mp lines 41-59.

    * Records with a non-blank LEI are grouped by ``cpty_lei``.  Within each
      group the record from the alphabetically-first ``source_system`` wins
      (CALYPSO < MUREX < SUMMIT).
    * Records with a blank LEI get a surrogate key ``source_id + "_" + source_system``.
    * Ratings are merged: the first non-null value across sources (ordered by
      source_system) is retained for SP, Moodys, and Fitch.
    """
    # Separate records with and without LEI
    df_with_lei = df_raw.filter(
        F.col("cpty_lei").isNotNull() & (F.trim(F.col("cpty_lei")) != "")
    )
    df_without_lei = df_raw.filter(
        F.col("cpty_lei").isNull() | (F.trim(F.col("cpty_lei")) == "")
    )

    # ── Records WITH LEI: window dedup ────────────────────────────────
    w = Window.partitionBy("cpty_lei").orderBy("source_system")

    # Pick winning row (row_number == 1 → alphabetically first source)
    df_deduped_lei = (
        df_with_lei
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Merge ratings across sources within each LEI group
    w_lei = Window.partitionBy("cpty_lei").orderBy("source_system")
    df_ratings = (
        df_with_lei
        .withColumn("_rn_sp", F.row_number().over(
            Window.partitionBy("cpty_lei")
            .orderBy(
                F.when(F.col("cpty_rating_sp").isNotNull() & (F.trim(F.col("cpty_rating_sp")) != ""), F.lit(0)).otherwise(F.lit(1)),
                F.col("source_system"),
            )
        ))
        .withColumn("_rn_moodys", F.row_number().over(
            Window.partitionBy("cpty_lei")
            .orderBy(
                F.when(F.col("cpty_rating_moodys").isNotNull() & (F.trim(F.col("cpty_rating_moodys")) != ""), F.lit(0)).otherwise(F.lit(1)),
                F.col("source_system"),
            )
        ))
        .withColumn("_rn_fitch", F.row_number().over(
            Window.partitionBy("cpty_lei")
            .orderBy(
                F.when(F.col("cpty_rating_fitch").isNotNull() & (F.trim(F.col("cpty_rating_fitch")) != ""), F.lit(0)).otherwise(F.lit(1)),
                F.col("source_system"),
            )
        ))
    )

    df_best_sp = (
        df_ratings.filter(F.col("_rn_sp") == 1)
        .select(F.col("cpty_lei"), F.col("cpty_rating_sp").alias("best_sp"))
    )
    df_best_moodys = (
        df_ratings.filter(F.col("_rn_moodys") == 1)
        .select(F.col("cpty_lei"), F.col("cpty_rating_moodys").alias("best_moodys"))
    )
    df_best_fitch = (
        df_ratings.filter(F.col("_rn_fitch") == 1)
        .select(F.col("cpty_lei"), F.col("cpty_rating_fitch").alias("best_fitch"))
    )

    df_deduped_lei = (
        df_deduped_lei
        .join(df_best_sp, on="cpty_lei", how="left")
        .join(df_best_moodys, on="cpty_lei", how="left")
        .join(df_best_fitch, on="cpty_lei", how="left")
        .withColumn("cpty_rating_sp",
                     F.when(F.col("best_sp").isNotNull() & (F.trim(F.col("best_sp")) != ""), F.col("best_sp"))
                     .otherwise(F.col("cpty_rating_sp")))
        .withColumn("cpty_rating_moodys",
                     F.when(F.col("best_moodys").isNotNull() & (F.trim(F.col("best_moodys")) != ""), F.col("best_moodys"))
                     .otherwise(F.col("cpty_rating_moodys")))
        .withColumn("cpty_rating_fitch",
                     F.when(F.col("best_fitch").isNotNull() & (F.trim(F.col("best_fitch")) != ""), F.col("best_fitch"))
                     .otherwise(F.col("cpty_rating_fitch")))
        .drop("best_sp", "best_moodys", "best_fitch")
    )

    # ── Records WITHOUT LEI: surrogate key ────────────────────────────
    df_without_lei = df_without_lei.withColumn(
        "cpty_lei",
        F.concat(F.col("cpty_source_id"), F.lit("_"), F.col("source_system")),
    )

    # Union
    return df_deduped_lei.unionByName(df_without_lei, allowMissingColumns=True)


# ── Conform counterparties ────────────────────────────────────────────────

def conform_counterparties(df_deduped: DataFrame) -> DataFrame:
    """Map deduplicated counterparties to the ``counterparty_conformed_t`` schema.

    Reference: txfm_counterparty_hierarchy.mp lines 64-111.
    """
    return (
        df_deduped
        .select(
            F.col("cpty_source_id").alias("counterparty_id"),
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
            F.col("cpty_rating_sp").alias("rating_sp"),
            F.col("cpty_rating_moodys").alias("rating_moodys"),
            F.col("cpty_rating_fitch").alias("rating_fitch"),
            F.col("cpty_internal_rating").alias("internal_rating"),
            F.lit(None).cast("decimal(18,8)").alias("pd_1y"),
            F.lit(None).cast("decimal(18,8)").alias("lgd_pct"),
            F.when(
                F.col("cpty_netting_agreement").isNotNull() & (F.trim(F.col("cpty_netting_agreement")) != ""),
                F.lit("1"),
            ).otherwise(F.lit("0")).alias("netting_eligible"),
            F.col("cpty_csa_flag").alias("csa_flag"),
            F.col("cpty_ccp_flag").alias("ccp_member_flag"),
            F.lit(None).cast("string").alias("is_internal"),
            _derive_regulatory_class().alias("regulatory_class"),
            _derive_regulatory_class().alias("basel_asset_class"),
            F.lit(None).cast("string").alias("kyc_status"),
            F.lit(None).cast("string").alias("kyc_review_date"),
            F.lit("ACTIVE").alias("status"),
            F.lit(None).cast("string").alias("valid_from_date"),
            F.lit("9999-12-31").alias("valid_to_date"),
            F.lit("1").alias("is_current"),
            F.lit(None).cast("string").alias("batch_id"),
            F.lit(None).cast("string").alias("load_timestamp"),
        )
    )


# ── Build hierarchy ───────────────────────────────────────────────────────

def build_hierarchy(
    df_conformed: DataFrame,
    df_hierarchy_ref: DataFrame,
) -> DataFrame:
    """Join conformed counterparties with the hierarchy reference data.

    Reference: txfm_counterparty_hierarchy.mp lines 115-126.

    Left join on ``counterparty_id == child_cpty_id``.  Populates
    ``parent_cpty_id`` and ``ultimate_parent_id`` where a match exists.
    """
    df_hier = df_hierarchy_ref.select(
        F.col("child_cpty_id"),
        F.col("parent_cpty_id").alias("hier_parent_cpty_id"),
        F.col("ultimate_parent_id").alias("hier_ultimate_parent_id"),
        F.col("hierarchy_level"),
    ).dropDuplicates(["child_cpty_id"])

    df_result = df_conformed.join(
        df_hier,
        df_conformed["counterparty_id"] == df_hier["child_cpty_id"],
        "left",
    )

    df_result = (
        df_result
        .withColumn(
            "parent_cpty_id",
            F.when(F.col("hier_parent_cpty_id").isNotNull(), F.col("hier_parent_cpty_id"))
            .otherwise(F.col("parent_cpty_id")),
        )
        .withColumn(
            "ultimate_parent_id",
            F.when(F.col("hier_ultimate_parent_id").isNotNull(), F.col("hier_ultimate_parent_id"))
            .otherwise(F.col("ultimate_parent_id")),
        )
        .drop("child_cpty_id", "hier_parent_cpty_id", "hier_ultimate_parent_id", "hierarchy_level")
    )

    return df_result
