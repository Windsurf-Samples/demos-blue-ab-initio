"""Market data validation transform.

Migrated from mp/transform/txfm_market_data_validation.mp (102 lines).

Logic:
  - Read current + previous day EOD prices
  - Left outer join on instrument_id
  - Stale price detection: abs((curr - prev) / prev) < STALE_THRESHOLD_PCT
  - Outlier detection: pct_change > OUTLIER_THRESHOLD_PCT
  - New prices (no previous day) -> price_status = "NEW"
  - Split into validated (VALID/NEW) and flagged (OUTLIER/stale) outputs
"""

import logging
import sys
from datetime import datetime, timedelta
from typing import Any, Dict

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from schemas.market_data_schemas import eod_price_t
from utils.config_loader import load_config
from utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)


def validate_market_data(
    spark: SparkSession,
    config: Dict[str, Any],
    business_date: str,
    batch_id: str,
) -> tuple[str, str]:
    """Validate EOD prices against the previous day.

    Returns (validated_path, flagged_path).
    """
    extract_dir = config["directories"]["extract"]
    output_dir = config["directories"]["output"]
    reject_dir = config["directories"]["reject"]

    stale_threshold = config["thresholds"]["stale_threshold_pct"]
    outlier_threshold = config["thresholds"]["outlier_threshold_pct"]

    validated_path = f"{output_dir}/validated_prices_{business_date}.dat"
    flagged_path = f"{reject_dir}/flagged_prices_{business_date}.dat"

    # Read current day
    df_current = spark.read.csv(
        f"{extract_dir}/eod_prices_{business_date}.dat",
        sep="|", header=True, schema=eod_price_t,
    )

    # Read previous day (handle missing file with try/except)
    prev_date = (
        datetime.strptime(business_date, "%Y-%m-%d") - timedelta(days=1)
    ).strftime("%Y-%m-%d")

    df_prev: DataFrame
    try:
        df_prev = spark.read.csv(
            f"{extract_dir}/eod_prices_{prev_date}.dat",
            sep="|", header=True, schema=eod_price_t,
        )
    except Exception:
        logger.warning(
            "Previous day prices not found for %s, all prices will be NEW",
            prev_date,
        )
        df_prev = spark.createDataFrame([], schema=eod_price_t)

    # Alias for join
    curr = df_current.alias("curr")
    prev = df_prev.select(
        F.col("instrument_id").alias("prev_instrument_id"),
        F.col("close_price").alias("prev_close_price"),
    ).alias("prev")

    # Left outer join on instrument_id
    df_joined = curr.join(
        prev,
        F.col("curr.instrument_id") == F.col("prev.prev_instrument_id"),
        "left",
    )

    # Calculate percentage change
    df_joined = df_joined.withColumn(
        "pct_change",
        F.when(
            F.col("prev_close_price").isNotNull()
            & (F.col("prev_close_price") != 0),
            F.abs(
                (F.col("curr.close_price") - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        ).otherwise(F.lit(None)),
    )

    # Stale price detection
    df_joined = df_joined.withColumn(
        "stale_flag",
        F.when(
            F.col("pct_change").isNotNull()
            & (F.col("pct_change") < stale_threshold),
            F.lit("1"),
        ).otherwise(F.lit("0")),
    )

    # Price status derivation
    df_joined = df_joined.withColumn(
        "price_status",
        F.when(F.col("prev_close_price").isNull(), F.lit("NEW"))
        .when(F.col("pct_change") > outlier_threshold, F.lit("OUTLIER"))
        .otherwise(F.lit("VALID")),
    )

    # Add batch metadata
    df_result = df_joined.select(
        F.col("curr.instrument_id"),
        F.col("curr.instrument_name"),
        F.col("curr.instrument_type"),
        F.col("curr.business_date"),
        F.col("curr.data_source"),
        F.col("curr.ccy_code"),
        F.col("curr.mid_price"),
        F.col("curr.bid_price"),
        F.col("curr.ask_price"),
        F.col("curr.open_price"),
        F.col("curr.high_price"),
        F.col("curr.low_price"),
        F.col("curr.close_price"),
        F.col("curr.volume"),
        F.col("curr.settlement_price"),
        F.col("price_status"),
        F.col("stale_flag"),
        F.lit(batch_id).alias("batch_id"),
        F.current_timestamp().alias("load_timestamp"),
    )

    # Split: validated (VALID/NEW) vs flagged (OUTLIER/stale)
    df_validated = df_result.filter(
        (F.col("price_status").isin("VALID", "NEW"))
        & (F.col("stale_flag") == "0")
    )
    df_flagged = df_result.filter(
        (F.col("price_status") == "OUTLIER")
        | (F.col("stale_flag") == "1")
    )

    df_validated.write.csv(
        validated_path, sep="|", header=True, mode="overwrite",
    )
    df_flagged.write.csv(
        flagged_path, sep="|", header=True, mode="overwrite",
    )

    logger.info(
        "Validation complete: %d validated, %d flagged",
        df_validated.count(),
        df_flagged.count(),
    )
    return validated_path, flagged_path


def main() -> None:
    """CLI entry point."""
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    business_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-15"
    batch_id = sys.argv[3] if len(sys.argv) > 3 else "EOD_20240115"

    config = load_config(environment)
    spark = get_spark_session(
        environment, app_name="txfm-market-data-validation", config=config,
    )

    try:
        validate_market_data(spark, config, business_date, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
