"""SparkSession factory for GMRD PySpark ETL."""

from pyspark.sql import SparkSession

from utils.config_loader import load_config


def get_spark_session(app_name: str = "gmrd-pyspark", env: str = "dev") -> SparkSession:
    """Create and return a SparkSession configured for the given environment.

    In local/test mode the session runs with ``master("local[*]")``.  The
    configuration values (e.g. parallelism) are loaded from the YAML config
    files via :func:`config_loader.load_config`.

    Parameters
    ----------
    app_name:
        Spark application name.
    env:
        Environment identifier (``dev``, ``sit``, ``uat``, ``prod``).

    Returns
    -------
    SparkSession
    """
    config = load_config(env)
    max_parallelism = config.get("processing", {}).get("max_parallelism", 4)

    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(max_parallelism))
        .config("spark.default.parallelism", str(max_parallelism))
        .config("spark.driver.memory", "2g")
    )

    return builder.getOrCreate()
