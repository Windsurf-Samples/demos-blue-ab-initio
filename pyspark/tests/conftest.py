"""Shared pytest fixtures for GMRD PySpark tests."""

import os
import sys

import pytest
from pyspark.sql import SparkSession

# Ensure the pyspark project root is on sys.path so that
# ``import schemas``, ``import transform``, etc. work.
_PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)


@pytest.fixture(scope="session")
def spark():
    """Session-scoped SparkSession for all tests."""
    session = (
        SparkSession.builder
        .master("local[*]")
        .appName("gmrd-pyspark-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def fixtures_dir():
    """Return the absolute path to ``tests/fixtures``."""
    return os.path.join(os.path.dirname(__file__), "fixtures")


@pytest.fixture
def input_dir(fixtures_dir):
    """Return the absolute path to ``tests/fixtures/input``."""
    return os.path.join(fixtures_dir, "input")


@pytest.fixture
def expected_dir(fixtures_dir):
    """Return the absolute path to ``tests/fixtures/expected``."""
    return os.path.join(fixtures_dir, "expected")
