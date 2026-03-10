"""Shared pytest fixtures for GMRD PySpark tests."""

import os
import sys

import pytest
from pyspark.sql import SparkSession

# Add pyspark project root to sys.path so imports resolve
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


@pytest.fixture(scope="session")
def spark():
    """Create a local-mode SparkSession for testing."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("gmrd-test")
        .config("spark.sql.session.timeZone", "Europe/London")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_config():
    """Return a minimal config dict for testing."""
    return {
        "thresholds": {
            "stale_threshold_pct": 0.001,
            "outlier_threshold_pct": 0.20,
        },
        "asset_class_mapping": {
            "IRS": "IR", "FRA": "IR", "SWAP": "IR", "SWAPTION": "IR",
            "CAP": "IR", "FLOOR": "IR",
            "FX_SPOT": "FX", "FX_FWD": "FX", "NDF": "FX",
            "EQUITY_SWAP": "EQ", "CFD": "EQ", "ETF": "EQ",
            "CDS": "CR", "CDO": "CR", "CLN": "CR",
            "COMMODITY_SWAP": "CO", "COMMODITY_FWD": "CO",
        },
        "region_mapping": {
            "GB": "EMEA", "DE": "EMEA", "FR": "EMEA", "US": "AMERICAS",
            "CA": "AMERICAS", "JP": "APAC", "SG": "APAC", "AU": "APAC",
        },
        "regulatory_class_mapping": {
            "SOVEREIGN": "SOVEREIGN", "CENTRAL_BANK": "SOVEREIGN",
            "BANK": "INSTITUTION", "CORPORATE": "CORPORATE",
        },
        "tables": {
            "staging": {
                "trades_calypso": "GMRD_STG_DB.STG_TRADES_CALYPSO",
                "trades_murex": "GMRD_STG_DB.STG_TRADES_MUREX",
                "trades_summit": "GMRD_STG_DB.STG_TRADES_SUMMIT",
            },
            "core": {
                "counterparties": "GMRD_CORE_DB.CTR_COUNTERPARTIES",
            },
            "audit": {
                "batch_control": "GMRD_CORE_DB.AUD_BATCH_CONTROL",
                "data_lineage": "GMRD_CORE_DB.AUD_DATA_LINEAGE",
                "data_quality_log": "GMRD_CORE_DB.AUD_DATA_QUALITY_LOG",
            },
        },
        "directories": {
            "extract": "/tmp/gmrd_test/extract",
            "output": "/tmp/gmrd_test/output",
            "reject": "/tmp/gmrd_test/reject",
        },
        "processing": {
            "max_parallelism": 2,
            "batch_size": 1000,
        },
    }
