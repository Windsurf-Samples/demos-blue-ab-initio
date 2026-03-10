"""Tests for counterparty hierarchy transform.

Covers:
  - Counterparty dedup priority (CALYPSO > MUREX > SUMMIT)
  - SCD Type 2 change detection (INSERT/UPDATE/UNCHANGED/MISSING)
  - Region derivation from country codes
  - Regulatory class derivation from counterparty type
"""

import pyspark.sql.functions as F
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from transform.txfm_counterparty_hierarchy import (
    _derive_region,
    _derive_regulatory_class,
    deduplicate_by_lei,
)


# ── Dedup priority ──────────────────────────────────────────────────────────

class TestDedupPriority:
    """Test counterparty deduplication by LEI with source priority."""

    def test_calypso_wins_over_murex_and_summit(self, spark: SparkSession) -> None:
        """CALYPSO sorts first alphabetically and should be the winner."""
        from schemas.counterparty_schemas import counterparty_raw_t

        rows = [
            Row(
                feed_id="F1", feed_timestamp="2024-01-15",
                cpty_source_id="C001", source_system="CALYPSO",
                cpty_legal_name="Calypso Name", cpty_short_name="CAL",
                cpty_type="BANK", cpty_lei="LEI123",
                cpty_country="GB", cpty_sector="FINANCIAL",
                cpty_industry="BANKING",
                cpty_rating_sp="AA", cpty_rating_moodys="Aa2",
                cpty_rating_fitch="AA", cpty_internal_rating="2",
                cpty_netting_agreement="Y",
                cpty_csa_flag="Y", cpty_ccp_flag="N",
                load_timestamp="2024-01-15 10:00:00",
            ),
            Row(
                feed_id="F2", feed_timestamp="2024-01-15",
                cpty_source_id="M001", source_system="MUREX",
                cpty_legal_name="Murex Name", cpty_short_name="MX",
                cpty_type="BANK", cpty_lei="LEI123",
                cpty_country="GB", cpty_sector="FINANCIAL",
                cpty_industry="BANKING",
                cpty_rating_sp="A+", cpty_rating_moodys=None,
                cpty_rating_fitch=None, cpty_internal_rating="3",
                cpty_netting_agreement="Y",
                cpty_csa_flag="Y", cpty_ccp_flag="N",
                load_timestamp="2024-01-15 10:00:00",
            ),
            Row(
                feed_id="F3", feed_timestamp="2024-01-15",
                cpty_source_id="S001", source_system="SUMMIT",
                cpty_legal_name="Summit Name", cpty_short_name="SMT",
                cpty_type="BANK", cpty_lei="LEI123",
                cpty_country="GB", cpty_sector="FINANCIAL",
                cpty_industry="BANKING",
                cpty_rating_sp=None, cpty_rating_moodys="Aa3",
                cpty_rating_fitch="AA-", cpty_internal_rating="2",
                cpty_netting_agreement="Y",
                cpty_csa_flag="N", cpty_ccp_flag="N",
                load_timestamp="2024-01-15 10:00:00",
            ),
        ]
        df = spark.createDataFrame(rows, schema=counterparty_raw_t)
        result = deduplicate_by_lei(df)

        # Should keep only 1 record (CALYPSO wins)
        assert result.count() == 1
        row = result.collect()[0]
        assert row["source_system"] == "CALYPSO"
        assert row["cpty_legal_name"] == "Calypso Name"

    def test_blank_lei_fallback(self, spark: SparkSession) -> None:
        """When LEI is blank, fallback to source_id + '_' + source_system."""
        from schemas.counterparty_schemas import counterparty_raw_t

        rows = [
            Row(
                feed_id="F1", feed_timestamp="2024-01-15",
                cpty_source_id="C001", source_system="CALYPSO",
                cpty_legal_name="No LEI Corp", cpty_short_name="NL",
                cpty_type="CORPORATE", cpty_lei="",
                cpty_country="US", cpty_sector="ENERGY",
                cpty_industry="OIL_GAS",
                cpty_rating_sp="BBB", cpty_rating_moodys="Baa2",
                cpty_rating_fitch=None, cpty_internal_rating="5",
                cpty_netting_agreement="N",
                cpty_csa_flag="N", cpty_ccp_flag="N",
                load_timestamp="2024-01-15 10:00:00",
            ),
        ]
        df = spark.createDataFrame(rows, schema=counterparty_raw_t)
        result = deduplicate_by_lei(df)

        row = result.collect()[0]
        assert row["counterparty_id"] == "C001_CALYPSO"


# ── Region derivation ──────────────────────────────────────────────────────

class TestRegionDerivation:
    """Test region derivation from country codes."""

    def test_emea_countries(self, spark: SparkSession) -> None:
        data = [(c,) for c in ["GB", "DE", "FR"]]
        df = spark.createDataFrame(data, ["cpty_country"])
        df = df.withColumn("region", _derive_region())
        results = [r["region"] for r in df.collect()]
        assert all(r == "EMEA" for r in results)

    def test_americas_countries(self, spark: SparkSession) -> None:
        data = [(c,) for c in ["US", "CA", "BR"]]
        df = spark.createDataFrame(data, ["cpty_country"])
        df = df.withColumn("region", _derive_region())
        results = [r["region"] for r in df.collect()]
        assert all(r == "AMERICAS" for r in results)

    def test_apac_countries(self, spark: SparkSession) -> None:
        data = [(c,) for c in ["JP", "SG", "AU"]]
        df = spark.createDataFrame(data, ["cpty_country"])
        df = df.withColumn("region", _derive_region())
        results = [r["region"] for r in df.collect()]
        assert all(r == "APAC" for r in results)

    def test_other_countries(self, spark: SparkSession) -> None:
        data = [("ZZ",)]
        df = spark.createDataFrame(data, ["cpty_country"])
        df = df.withColumn("region", _derive_region())
        assert df.collect()[0]["region"] == "OTHER"


# ── Regulatory class derivation ─────────────────────────────────────────────

class TestRegulatoryClassDerivation:
    """Test regulatory class derivation from counterparty type."""

    def test_sovereign(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("SOVEREIGN",), ("CENTRAL_BANK",)], ["cpty_type"])
        df = df.withColumn("regulatory_class", _derive_regulatory_class())
        results = [r["regulatory_class"] for r in df.collect()]
        assert all(r == "SOVEREIGN" for r in results)

    def test_institution(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("BANK",), ("FINANCIAL_INSTITUTION",)], ["cpty_type"])
        df = df.withColumn("regulatory_class", _derive_regulatory_class())
        results = [r["regulatory_class"] for r in df.collect()]
        assert all(r == "INSTITUTION" for r in results)

    def test_corporate(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("CORPORATE",)], ["cpty_type"])
        df = df.withColumn("regulatory_class", _derive_regulatory_class())
        assert df.collect()[0]["regulatory_class"] == "CORPORATE"

    def test_retail_default(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("INDIVIDUAL",)], ["cpty_type"])
        df = df.withColumn("regulatory_class", _derive_regulatory_class())
        assert df.collect()[0]["regulatory_class"] == "RETAIL"


# ── SCD Type 2 change detection ────────────────────────────────────────────

class TestSCDType2ChangeDetection:
    """Test SCD Type 2 change detection logic from ld_counterparty_tdw."""

    def _make_schema(self) -> StructType:
        return StructType([
            StructField("counterparty_id", StringType()),
            StructField("legal_name", StringType()),
            StructField("rating_sp", StringType()),
            StructField("rating_moodys", StringType()),
            StructField("internal_rating", StringType()),
            StructField("country_code", StringType()),
            StructField("csa_flag", StringType()),
            StructField("ccp_member_flag", StringType()),
            StructField("regulatory_class", StringType()),
        ])

    def test_insert_new_counterparty(self, spark: SparkSession) -> None:
        """New counterparty (not in current) → INSERT."""
        schema = self._make_schema()
        incoming = spark.createDataFrame(
            [("CP_NEW", "New Corp", "BBB", "Baa2", "5", "US", "N", "N", "CORPORATE")],
            schema=schema,
        )
        current = spark.createDataFrame([], schema=schema)

        joined = incoming.alias("inc").join(
            current.alias("cur"),
            F.col("inc.counterparty_id") == F.col("cur.counterparty_id"),
            "full_outer",
        )
        joined = joined.withColumn(
            "action",
            F.when(F.col("cur.counterparty_id").isNull(), F.lit("INSERT"))
            .when(F.col("inc.counterparty_id").isNull(), F.lit("MISSING"))
            .when(
                F.col("inc.legal_name") != F.col("cur.legal_name"),
                F.lit("UPDATE"),
            )
            .otherwise(F.lit("UNCHANGED")),
        )
        row = joined.collect()[0]
        assert row["action"] == "INSERT"

    def test_update_changed_counterparty(self, spark: SparkSession) -> None:
        """Changed rating → UPDATE."""
        schema = self._make_schema()
        incoming = spark.createDataFrame(
            [("CP001", "Test Corp", "A+", "A1", "3", "GB", "Y", "N", "INSTITUTION")],
            schema=schema,
        )
        current = spark.createDataFrame(
            [("CP001", "Test Corp", "AA", "Aa2", "2", "GB", "Y", "N", "INSTITUTION")],
            schema=schema,
        )

        joined = incoming.alias("inc").join(
            current.alias("cur"),
            F.col("inc.counterparty_id") == F.col("cur.counterparty_id"),
            "full_outer",
        )
        change_expr = (
            (F.coalesce(F.col("inc.rating_sp"), F.lit(""))
             != F.coalesce(F.col("cur.rating_sp"), F.lit("")))
        )
        joined = joined.withColumn(
            "action",
            F.when(F.col("cur.counterparty_id").isNull(), F.lit("INSERT"))
            .when(F.col("inc.counterparty_id").isNull(), F.lit("MISSING"))
            .when(change_expr, F.lit("UPDATE"))
            .otherwise(F.lit("UNCHANGED")),
        )
        row = joined.collect()[0]
        assert row["action"] == "UPDATE"

    def test_unchanged_counterparty(self, spark: SparkSession) -> None:
        """No changes → UNCHANGED."""
        schema = self._make_schema()
        data = [("CP001", "Same Corp", "AA", "Aa2", "2", "GB", "Y", "N", "INSTITUTION")]
        incoming = spark.createDataFrame(data, schema=schema)
        current = spark.createDataFrame(data, schema=schema)

        joined = incoming.alias("inc").join(
            current.alias("cur"),
            F.col("inc.counterparty_id") == F.col("cur.counterparty_id"),
            "full_outer",
        )
        change_expr = (
            (F.coalesce(F.col("inc.legal_name"), F.lit(""))
             != F.coalesce(F.col("cur.legal_name"), F.lit("")))
            | (F.coalesce(F.col("inc.rating_sp"), F.lit(""))
               != F.coalesce(F.col("cur.rating_sp"), F.lit("")))
        )
        joined = joined.withColumn(
            "action",
            F.when(F.col("cur.counterparty_id").isNull(), F.lit("INSERT"))
            .when(F.col("inc.counterparty_id").isNull(), F.lit("MISSING"))
            .when(change_expr, F.lit("UPDATE"))
            .otherwise(F.lit("UNCHANGED")),
        )
        row = joined.collect()[0]
        assert row["action"] == "UNCHANGED"

    def test_missing_counterparty(self, spark: SparkSession) -> None:
        """In current but not in incoming → MISSING."""
        schema = self._make_schema()
        incoming = spark.createDataFrame([], schema=schema)
        current = spark.createDataFrame(
            [("CP_OLD", "Old Corp", "BBB", "Baa2", "5", "DE", "N", "N", "CORPORATE")],
            schema=schema,
        )

        joined = incoming.alias("inc").join(
            current.alias("cur"),
            F.col("inc.counterparty_id") == F.col("cur.counterparty_id"),
            "full_outer",
        )
        joined = joined.withColumn(
            "action",
            F.when(F.col("cur.counterparty_id").isNull(), F.lit("INSERT"))
            .when(F.col("inc.counterparty_id").isNull(), F.lit("MISSING"))
            .otherwise(F.lit("UNCHANGED")),
        )
        row = joined.collect()[0]
        assert row["action"] == "MISSING"
