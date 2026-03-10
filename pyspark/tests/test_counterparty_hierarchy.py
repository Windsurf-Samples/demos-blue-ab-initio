"""Tests for counterparty deduplication, conformation, and hierarchy building.

Exercises:
- LEI-based deduplication with CALYPSO priority
- Blank-LEI surrogate key generation
- Rating merge across sources
- Region derivation (EMEA, AMERICAS, APAC, OTHER)
- Regulatory class derivation
- Hierarchy join (match / no match)
- Full pipeline comparison against golden expected
"""

import os

import pytest
from pyspark.sql import functions as F

from transform.txfm_counterparty_hierarchy import (
    build_hierarchy,
    conform_counterparties,
    deduplicate_counterparties,
)


def _read_pipe_csv(spark, path):
    return spark.read.csv(path, header=True, sep="|", inferSchema=False)


# ── Deduplication ─────────────────────────────────────────────────────────

class TestDeduplicateCounterparties:
    def _get_deduped(self, spark, input_dir):
        df_raw = _read_pipe_csv(spark, os.path.join(input_dir, "counterparty_raw_sample.csv"))
        return deduplicate_counterparties(df_raw)

    def test_calypso_priority(self, spark, input_dir):
        """For shared LEIs, CALYPSO record should win (alphabetically first)."""
        df = self._get_deduped(spark, input_dir)
        lei1_rows = df.filter(F.col("cpty_lei") == "LEI0001").collect()
        assert len(lei1_rows) == 1
        assert lei1_rows[0].source_system == "CALYPSO"
        assert lei1_rows[0].cpty_legal_name == "Bank of America Corporation"

    def test_dedup_reduces_count(self, spark, input_dir):
        """15 raw records should reduce: 3 LEIs x 3 sources each → 3, plus 4 unique + 2 no-LEI."""
        df = self._get_deduped(spark, input_dir)
        # 3 shared LEIs (LEI0001, LEI0002, LEI0003) → 3 records
        # 4 unique LEIs (LEI0004-LEI0007) → 4 records
        # 2 blank LEIs → 2 records (surrogate keys)
        assert df.count() == 9

    def test_blank_lei_surrogate_key(self, spark, input_dir):
        """Records with blank LEI should get surrogate key = source_id + '_' + source_system."""
        df = self._get_deduped(spark, input_dir)
        surrogate_rows = df.filter(
            F.col("cpty_lei").contains("_")
        ).collect()
        assert len(surrogate_rows) == 2
        surrogate_keys = {r.cpty_lei for r in surrogate_rows}
        assert "CPTY_LOCAL_MX1_MUREX" in surrogate_keys
        assert "CPTY_LOCAL_SMT1_SUMMIT" in surrogate_keys

    def test_rating_merge_sp(self, spark, input_dir):
        """For LEI0001, SP rating should come from CALYPSO (A+)."""
        df = self._get_deduped(spark, input_dir)
        row = df.filter(F.col("cpty_lei") == "LEI0001").collect()[0]
        assert row.cpty_rating_sp == "A+"

    def test_rating_merge_moodys(self, spark, input_dir):
        """For LEI0002, Moodys rating should be merged from MUREX/SUMMIT (A1)."""
        df = self._get_deduped(spark, input_dir)
        row = df.filter(F.col("cpty_lei") == "LEI0002").collect()[0]
        assert row.cpty_rating_moodys == "A1"

    def test_rating_merge_fitch(self, spark, input_dir):
        """For LEI0001, Fitch rating should be merged from SUMMIT (A+)."""
        df = self._get_deduped(spark, input_dir)
        row = df.filter(F.col("cpty_lei") == "LEI0001").collect()[0]
        assert row.cpty_rating_fitch == "A+"


# ── Region derivation ────────────────────────────────────────────────────

@pytest.mark.parametrize("country, expected_region", [
    ("GB", "EMEA"),
    ("DE", "EMEA"),
    ("FR", "EMEA"),
    ("CH", "EMEA"),
    ("US", "AMERICAS"),
    ("CA", "AMERICAS"),
    ("BR", "AMERICAS"),
    ("JP", "APAC"),
    ("CN", "APAC"),
    ("HK", "APAC"),
    ("AU", "APAC"),
    ("SG", "APAC"),
    ("XX", "OTHER"),
    ("ZZ", "OTHER"),
])
def test_region_derivation(spark, country, expected_region):
    df = spark.createDataFrame(
        [("ID1", "CALYPSO", "Name", "Short", "BANK", "LEI_TEST", country,
          "SEC", "IND", "A", "Aa2", "A", "IG1", "ISDA", "1", "0", "2025-01-01",
          "F1", "2025-01-01")],
        schema=[
            "cpty_source_id", "source_system", "cpty_legal_name",
            "cpty_short_name", "cpty_type", "cpty_lei", "cpty_country",
            "cpty_sector", "cpty_industry", "cpty_rating_sp",
            "cpty_rating_moodys", "cpty_rating_fitch", "cpty_internal_rating",
            "cpty_netting_agreement", "cpty_csa_flag", "cpty_ccp_flag",
            "load_timestamp", "feed_id", "feed_timestamp",
        ],
    )
    result = conform_counterparties(df)
    row = result.collect()[0]
    assert row.region == expected_region


# ── Regulatory class derivation ──────────────────────────────────────────

@pytest.mark.parametrize("cpty_type, expected_class", [
    ("BANK", "FINANCIAL_INSTITUTION"),
    ("BROKER_DEALER", "FINANCIAL_INSTITUTION"),
    ("INSURANCE", "BUY_SIDE"),
    ("PENSION_FUND", "BUY_SIDE"),
    ("ASSET_MANAGER", "BUY_SIDE"),
    ("CORPORATE", "NON_FINANCIAL"),
    ("SOVEREIGN", "SOVEREIGN"),
    ("CENTRAL_BANK", "SOVEREIGN"),
    ("SUPRANATIONAL", "SOVEREIGN"),
    ("CCP", "CCP"),
    ("UNKNOWN_TYPE", "OTHER"),
])
def test_regulatory_class_derivation(spark, cpty_type, expected_class):
    df = spark.createDataFrame(
        [("ID1", "CALYPSO", "Name", "Short", cpty_type, "LEI_TEST", "GB",
          "SEC", "IND", "A", "Aa2", "A", "IG1", "ISDA", "1", "0", "2025-01-01",
          "F1", "2025-01-01")],
        schema=[
            "cpty_source_id", "source_system", "cpty_legal_name",
            "cpty_short_name", "cpty_type", "cpty_lei", "cpty_country",
            "cpty_sector", "cpty_industry", "cpty_rating_sp",
            "cpty_rating_moodys", "cpty_rating_fitch", "cpty_internal_rating",
            "cpty_netting_agreement", "cpty_csa_flag", "cpty_ccp_flag",
            "load_timestamp", "feed_id", "feed_timestamp",
        ],
    )
    result = conform_counterparties(df)
    row = result.collect()[0]
    assert row.regulatory_class == expected_class


# ── Hierarchy join ────────────────────────────────────────────────────────

class TestBuildHierarchy:
    def _get_full_pipeline(self, spark, input_dir):
        df_raw = _read_pipe_csv(spark, os.path.join(input_dir, "counterparty_raw_sample.csv"))
        df_hier = _read_pipe_csv(spark, os.path.join(input_dir, "hierarchy_ref_sample.csv"))
        df_deduped = deduplicate_counterparties(df_raw)
        df_conformed = conform_counterparties(df_deduped)
        return build_hierarchy(df_conformed, df_hier)

    def test_parent_populated(self, spark, input_dir):
        """Counterparties with hierarchy entries should have parent_cpty_id set."""
        df = self._get_full_pipeline(spark, input_dir)
        row = df.filter(F.col("counterparty_id") == "CPTY001").collect()[0]
        assert row.parent_cpty_id == "CPTY001_PARENT"
        assert row.ultimate_parent_id == "CPTY001_ULT"

    def test_no_hierarchy_null_parent(self, spark, input_dir):
        """Counterparties without hierarchy entries should have null parent."""
        df = self._get_full_pipeline(spark, input_dir)
        # The surrogate-key counterparty won't be in hierarchy_ref
        surrogate_rows = df.filter(F.col("lei_code").contains("_")).collect()
        for r in surrogate_rows:
            assert r.parent_cpty_id is None

    def test_row_count_preserved(self, spark, input_dir):
        """Hierarchy join should not change the row count."""
        df_raw = _read_pipe_csv(spark, os.path.join(input_dir, "counterparty_raw_sample.csv"))
        df_hier = _read_pipe_csv(spark, os.path.join(input_dir, "hierarchy_ref_sample.csv"))
        df_deduped = deduplicate_counterparties(df_raw)
        df_conformed = conform_counterparties(df_deduped)
        df_with_hier = build_hierarchy(df_conformed, df_hier)
        assert df_with_hier.count() == df_conformed.count()

    def test_full_hierarchy_pipeline(self, spark, input_dir, expected_dir):
        df = self._get_full_pipeline(spark, input_dir)
        df_expected = _read_pipe_csv(
            spark, os.path.join(expected_dir, "counterparty_hierarchy_expected.csv")
        )
        assert df.count() == df_expected.count()

    def test_conformed_output(self, spark, input_dir, expected_dir):
        df_raw = _read_pipe_csv(spark, os.path.join(input_dir, "counterparty_raw_sample.csv"))
        df_deduped = deduplicate_counterparties(df_raw)
        df_conformed = conform_counterparties(df_deduped)
        df_expected = _read_pipe_csv(
            spark, os.path.join(expected_dir, "counterparty_conformed_expected.csv")
        )
        assert df_conformed.count() == df_expected.count()
