"""SparkSession factory with environment-aware configuration.

Creates a ``SparkSession`` pre-configured with the JDBC driver JARs required
for Teradata, Oracle, and Sybase connectivity.
"""

from typing import Any, Dict, Optional

from pyspark.sql import SparkSession

from utils.config_loader import load_config


def get_spark_session(
    environment: str,
    app_name: str = "gmrd-etl",
    config: Optional[Dict[str, Any]] = None,
) -> SparkSession:
    """Build a ``SparkSession`` for the given *environment*.

    Parameters
    ----------
    environment:
        One of ``dev``, ``sit``, ``uat``, ``prod``.
    app_name:
        Spark application name.
    config:
        Pre-loaded configuration dict.  If ``None`` the config will be loaded
        from the YAML files.

    Returns
    -------
    SparkSession
    """
    if config is None:
        config = load_config(environment)

    runtime = config.get("runtime", {})
    processing = config.get("processing", {})
    jdbc_jars = config.get("jdbc_jars", {})

    jar_list = ",".join(
        jar for jar in [
            jdbc_jars.get("teradata"),
            jdbc_jars.get("oracle"),
            jdbc_jars.get("sybase"),
        ]
        if jar
    )

    builder = (
        SparkSession.builder
        .appName(f"{app_name}-{environment}")
        .config("spark.sql.session.timeZone", "Europe/London")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )

    if jar_list:
        builder = builder.config("spark.jars", jar_list)

    max_memory = runtime.get("max_memory_mb")
    if max_memory:
        builder = builder.config("spark.driver.memory", f"{max_memory}m")

    parallelism = processing.get("max_parallelism")
    if parallelism:
        builder = builder.config(
            "spark.sql.shuffle.partitions", str(parallelism * 50)
        )

    log_level = runtime.get("log_level", "WARN")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(log_level)
    return session
