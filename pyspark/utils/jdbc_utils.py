"""JDBC reader/writer helpers with connection pooling and retry logic.

Encapsulates connection configuration from the 4 XFR files:
  - Oracle Calypso  (xfr/oracle_calypso.xfr)
  - Sybase Murex    (xfr/sybase_murex.xfr)
  - Oracle Summit   (xfr/oracle_summit.xfr)
  - Teradata GMRD   (xfr/teradata_gmrd.xfr)
"""

import logging
import time
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# JDBC property templates derived from XFR files
# ---------------------------------------------------------------------------

ORACLE_CALYPSO_PROPS = {
    "driver": "oracle.jdbc.OracleDriver",
    "fetchsize": "10000",
    "sessionInitStatement": (
        "BEGIN "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD'''; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_TIMESTAMP_FORMAT = "
        "''YYYY-MM-DD HH24:MI:SS.FF6'''; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_NUMERIC_CHARACTERS = ''.,''; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET CURRENT_SCHEMA = CALYPSO_OWNER'; "
        "END;"
    ),
    "_retry_errors": ["ORA-03113", "ORA-03114", "ORA-12541"],
    "_retry_count": 3,
    "_retry_interval": 15,
    "_min_connections": 1,
    "_max_connections": 8,
}

SYBASE_MUREX_PROPS = {
    "driver": "com.sybase.jdbc4.jdbc.SybDriver",
    "fetchsize": "5000",
    "sessionInitStatement": "SET DATEFORMAT ymd; SET LANGUAGE us_english; USE MXDM",
    "_retry_count": 3,
    "_retry_interval": 15,
    "_min_connections": 1,
    "_max_connections": 8,
}

ORACLE_SUMMIT_PROPS = {
    "driver": "oracle.jdbc.OracleDriver",
    "fetchsize": "10000",
    "sessionInitStatement": (
        "BEGIN "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD'''; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_TIMESTAMP_FORMAT = "
        "''YYYY-MM-DD HH24:MI:SS.FF6'''; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET CURRENT_SCHEMA = SUMMIT'; "
        "END;"
    ),
    "_retry_errors": ["ORA-03113", "ORA-03114", "ORA-12541"],
    "_retry_count": 3,
    "_retry_interval": 15,
    "_min_connections": 1,
    "_max_connections": 8,
}

TERADATA_PROPS = {
    "driver": "com.teradata.jdbc.TeraDriver",
    "fetchsize": "10000",
    "_load_method": "stream",
    "_max_sessions": 16,
    "_min_sessions": 4,
    "_tenacity_hours": 4,
    "_tenacity_sleep": 60,
    "_error_limit": 100,
    "_checkpoint_interval": 100000,
    "_retry_errors": ["2631", "2633", "3524", "3803"],
    "_retry_count": 3,
    "_retry_interval": 30,
}

SOURCE_PROFILES: Dict[str, Dict[str, Any]] = {
    "calypso": ORACLE_CALYPSO_PROPS,
    "murex": SYBASE_MUREX_PROPS,
    "summit": ORACLE_SUMMIT_PROPS,
    "teradata": TERADATA_PROPS,
}


def _build_jdbc_props(
    source: str,
    config: Dict[str, Any],
) -> Dict[str, str]:
    """Build a JDBC properties dict for the given *source*."""
    profile = dict(SOURCE_PROFILES.get(source, {}))
    source_cfg = config.get(source, {})

    props: Dict[str, str] = {}
    props["url"] = source_cfg.get("jdbc_url", "")
    props["user"] = source_cfg.get("username", "")
    props["password"] = source_cfg.get("password", "")
    props["driver"] = profile.get("driver", "")
    if "fetchsize" in profile:
        props["fetchsize"] = profile["fetchsize"]
    session_init = profile.get("sessionInitStatement")
    if session_init:
        props["sessionInitStatement"] = session_init
    return props


def jdbc_read(
    spark: SparkSession,
    source: str,
    config: Dict[str, Any],
    query: str,
    num_partitions: int = 1,
    partition_column: Optional[str] = None,
    lower_bound: Optional[int] = None,
    upper_bound: Optional[int] = None,
) -> DataFrame:
    """Read from a JDBC source with retry logic.

    Parameters
    ----------
    spark:
        Active ``SparkSession``.
    source:
        One of ``calypso``, ``murex``, ``summit``, ``teradata``.
    config:
        Merged application config dict.
    query:
        SQL query or table name.  Wrap sub-selects in parentheses with alias.
    num_partitions:
        Number of parallel JDBC readers.
    partition_column, lower_bound, upper_bound:
        Optional partitioning parameters for parallel reads.

    Returns
    -------
    DataFrame
    """
    props = _build_jdbc_props(source, config)
    profile = SOURCE_PROFILES.get(source, {})
    retry_count: int = profile.get("_retry_count", 3)
    retry_interval: int = profile.get("_retry_interval", 15)
    retry_errors: List[str] = profile.get("_retry_errors", [])

    for attempt in range(1, retry_count + 1):
        try:
            reader = (
                spark.read.format("jdbc")
                .option("url", props["url"])
                .option("user", props["user"])
                .option("password", props["password"])
                .option("driver", props["driver"])
                .option("dbtable", query)
                .option("fetchsize", props.get("fetchsize", "10000"))
            )
            session_init = props.get("sessionInitStatement")
            if session_init:
                reader = reader.option("sessionInitStatement", session_init)
            if num_partitions > 1 and partition_column:
                reader = (
                    reader
                    .option("numPartitions", str(num_partitions))
                    .option("partitionColumn", partition_column)
                    .option("lowerBound", str(lower_bound or 0))
                    .option("upperBound", str(upper_bound or 1000000))
                )
            return reader.load()
        except Exception as exc:
            msg = str(exc)
            if attempt < retry_count and any(e in msg for e in retry_errors):
                logger.warning(
                    "JDBC read attempt %d/%d failed (%s), retrying in %ds...",
                    attempt, retry_count, msg[:120], retry_interval,
                )
                time.sleep(retry_interval)
            else:
                raise
    raise RuntimeError("JDBC read failed after all retries")


def jdbc_write(
    df: DataFrame,
    source: str,
    config: Dict[str, Any],
    table: str,
    mode: str = "append",
    batch_size: int = 50000,
) -> None:
    """Write a DataFrame to a JDBC target with retry logic.

    Parameters
    ----------
    df:
        DataFrame to write.
    source:
        Target database identifier (usually ``teradata``).
    config:
        Merged application config dict.
    table:
        Target table in ``DATABASE.TABLE`` format.
    mode:
        Spark write mode (``append``, ``overwrite``, etc.).
    batch_size:
        JDBC batch size.
    """
    props = _build_jdbc_props(source, config)
    profile = SOURCE_PROFILES.get(source, {})
    retry_count: int = profile.get("_retry_count", 3)
    retry_interval: int = profile.get("_retry_interval", 15)
    retry_errors: List[str] = profile.get("_retry_errors", [])

    for attempt in range(1, retry_count + 1):
        try:
            (
                df.write.format("jdbc")
                .option("url", props["url"])
                .option("user", props["user"])
                .option("password", props["password"])
                .option("driver", props["driver"])
                .option("dbtable", table)
                .option("batchsize", str(batch_size))
                .mode(mode)
                .save()
            )
            return
        except Exception as exc:
            msg = str(exc)
            if attempt < retry_count and any(e in msg for e in retry_errors):
                logger.warning(
                    "JDBC write attempt %d/%d failed (%s), retrying in %ds...",
                    attempt, retry_count, msg[:120], retry_interval,
                )
                time.sleep(retry_interval)
            else:
                raise
    raise RuntimeError("JDBC write failed after all retries")


def execute_sql(
    source: str,
    config: Dict[str, Any],
    sql: str,
) -> None:
    """Execute a DDL/DML statement or stored procedure call via plain JDBC.

    Uses ``jaydebeapi`` for direct JDBC execution (stored procs, DDL).

    Parameters
    ----------
    source:
        Database identifier (``teradata``, ``calypso``, etc.).
    config:
        Merged application config dict.
    sql:
        SQL statement to execute.
    """
    import jaydebeapi  # type: ignore[import-untyped]

    props = _build_jdbc_props(source, config)
    profile = SOURCE_PROFILES.get(source, {})
    retry_count: int = profile.get("_retry_count", 3)
    retry_interval: int = profile.get("_retry_interval", 15)
    retry_errors: List[str] = profile.get("_retry_errors", [])

    for attempt in range(1, retry_count + 1):
        conn = None
        try:
            conn = jaydebeapi.connect(
                props["driver"],
                props["url"],
                [props["user"], props["password"]],
            )
            cursor = conn.cursor()
            cursor.execute(sql)
            cursor.close()
            conn.close()
            return
        except Exception as exc:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            msg = str(exc)
            if attempt < retry_count and any(e in msg for e in retry_errors):
                logger.warning(
                    "SQL exec attempt %d/%d failed (%s), retrying in %ds...",
                    attempt, retry_count, msg[:120], retry_interval,
                )
                time.sleep(retry_interval)
            else:
                raise
    raise RuntimeError("SQL execution failed after all retries")
