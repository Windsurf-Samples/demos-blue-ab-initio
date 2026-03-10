"""Post-load validation and reconciliation.

Migrated from scripts/post_load_validation.ksh (114 lines).

Converts BTEQ reconciliation queries to PySpark JDBC reads:
  - Trade counts: staging vs core per source system (tolerance: 10 rows)
  - Position counts: staging vs core (tolerance: 5 rows)
  - Market data completeness: price/FX/curve counts
  - Data quality summary from AUD_DATA_QUALITY_LOG
"""

import logging
import sys
from typing import Any, Dict, List

from pyspark.sql import SparkSession

from utils.config_loader import load_config
from utils.jdbc_utils import jdbc_read
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


def _run_trade_recon(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> List[Dict[str, str]]:
    """Reconcile trade counts: staging vs core per source system."""
    query = f"""(
        SELECT
            'TRADE_RECON' AS CHECK_NAME,
            stg.SOURCE_SYSTEM,
            stg.STG_COUNT,
            core.CORE_COUNT,
            stg.STG_COUNT - COALESCE(core.CORE_COUNT, 0) AS DIFFERENCE,
            CASE WHEN stg.STG_COUNT = COALESCE(core.CORE_COUNT, 0) THEN 'PASS'
                 WHEN ABS(stg.STG_COUNT - COALESCE(core.CORE_COUNT, 0)) <= 10 THEN 'WARNING'
                 ELSE 'FAIL'
            END AS STATUS
        FROM (
            SELECT 'CALYPSO' AS SOURCE_SYSTEM, COUNT(*) AS STG_COUNT
            FROM GMRD_STG_DB.STG_TRADES_CALYPSO WHERE BATCH_ID = '{batch_id}'
            UNION ALL
            SELECT 'MUREX', COUNT(*)
            FROM GMRD_STG_DB.STG_TRADES_MUREX WHERE BATCH_ID = '{batch_id}'
            UNION ALL
            SELECT 'SUMMIT', COUNT(*)
            FROM GMRD_STG_DB.STG_TRADES_SUMMIT WHERE BATCH_ID = '{batch_id}'
        ) stg
        LEFT JOIN (
            SELECT SOURCE_SYSTEM, COUNT(*) AS CORE_COUNT
            FROM GMRD_CORE_DB.TRD_TRADES
            WHERE BATCH_ID = '{batch_id}' AND IS_CURRENT = 1
            GROUP BY SOURCE_SYSTEM
        ) core ON stg.SOURCE_SYSTEM = core.SOURCE_SYSTEM
    ) t"""

    df = jdbc_read(spark, "teradata", config, query)
    results = [row.asDict() for row in df.collect()]
    for row in results:
        logger.info(
            "Trade recon [%s]: stg=%s core=%s diff=%s status=%s",
            row.get("SOURCE_SYSTEM"),
            row.get("STG_COUNT"),
            row.get("CORE_COUNT"),
            row.get("DIFFERENCE"),
            row.get("STATUS"),
        )
    return results


def _run_position_recon(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> List[Dict[str, str]]:
    """Reconcile position counts: staging vs core."""
    query = f"""(
        SELECT
            'POSITION_RECON' AS CHECK_NAME,
            stg.STG_COUNT,
            core.CORE_COUNT,
            stg.STG_COUNT - COALESCE(core.CORE_COUNT, 0) AS DIFFERENCE,
            CASE WHEN ABS(stg.STG_COUNT - COALESCE(core.CORE_COUNT, 0)) <= 5
                 THEN 'PASS' ELSE 'FAIL'
            END AS STATUS
        FROM (
            SELECT COUNT(*) AS STG_COUNT
            FROM GMRD_STG_DB.STG_POSITIONS_RAW WHERE BATCH_ID = '{batch_id}'
        ) stg
        CROSS JOIN (
            SELECT COUNT(*) AS CORE_COUNT
            FROM GMRD_CORE_DB.POS_DAILY_POSITIONS
            WHERE BUSINESS_DATE = DATE '{business_date}'
              AND BATCH_ID = '{batch_id}'
        ) core
    ) t"""

    df = jdbc_read(spark, "teradata", config, query)
    results = [row.asDict() for row in df.collect()]
    for row in results:
        logger.info(
            "Position recon: stg=%s core=%s diff=%s status=%s",
            row.get("STG_COUNT"),
            row.get("CORE_COUNT"),
            row.get("DIFFERENCE"),
            row.get("STATUS"),
        )
    return results


def _run_market_data_check(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> List[Dict[str, str]]:
    """Check market data completeness."""
    query = f"""(
        SELECT
            'MARKET_DATA_CHECK' AS CHECK_NAME,
            (SELECT COUNT(*) FROM GMRD_CORE_DB.MKT_EOD_PRICES
             WHERE BUSINESS_DATE = DATE '{business_date}'
               AND BATCH_ID = '{batch_id}') AS PRICE_COUNT,
            (SELECT COUNT(*) FROM GMRD_CORE_DB.MKT_FX_RATES
             WHERE BUSINESS_DATE = DATE '{business_date}'
               AND BATCH_ID = '{batch_id}') AS FX_COUNT,
            (SELECT COUNT(*) FROM GMRD_CORE_DB.MKT_YIELD_CURVES
             WHERE BUSINESS_DATE = DATE '{business_date}'
               AND BATCH_ID = '{batch_id}') AS CURVE_COUNT
    ) t"""

    df = jdbc_read(spark, "teradata", config, query)
    results = [row.asDict() for row in df.collect()]
    for row in results:
        logger.info(
            "Market data: prices=%s fx=%s curves=%s",
            row.get("PRICE_COUNT"),
            row.get("FX_COUNT"),
            row.get("CURVE_COUNT"),
        )
    return results


def _run_dq_summary(
    spark: SparkSession,
    config: Dict[str, Any],
    batch_id: str,
) -> List[Dict[str, str]]:
    """Data quality summary from AUD_DATA_QUALITY_LOG."""
    query = f"""(
        SELECT STATUS, COUNT(*) AS CHECK_COUNT
        FROM GMRD_CORE_DB.AUD_DATA_QUALITY_LOG
        WHERE BATCH_ID = '{batch_id}'
        GROUP BY STATUS
        ORDER BY STATUS
    ) t"""

    df = jdbc_read(spark, "teradata", config, query)
    results = [row.asDict() for row in df.collect()]
    for row in results:
        logger.info(
            "DQ summary: status=%s count=%s",
            row.get("STATUS"),
            row.get("CHECK_COUNT"),
        )
    return results


def run_post_load_validation(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> bool:
    """Execute all post-load validation checks.

    Returns True if all checks pass or warn, False if any FAIL.
    """
    logger.info(
        "=== Post-Load Validation: %s (Batch: %s) ===",
        business_date, batch_id,
    )

    all_passed = True

    trade_results = _run_trade_recon(spark, config, business_date, batch_id)
    for row in trade_results:
        if row.get("STATUS") == "FAIL":
            all_passed = False

    pos_results = _run_position_recon(spark, config, business_date, batch_id)
    for row in pos_results:
        if row.get("STATUS") == "FAIL":
            all_passed = False

    _run_market_data_check(spark, config, business_date, batch_id)
    _run_dq_summary(spark, config, batch_id)

    logger.info("=== Validation Complete (passed=%s) ===", all_passed)
    return all_passed


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="post-load-validation", config=config,
    )

    try:
        passed = run_post_load_validation(spark, config, business_date, batch_id)
        sys.exit(0 if passed else 1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
