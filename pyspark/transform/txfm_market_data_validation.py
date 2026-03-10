"""Market data validation – stale price and outlier detection.

Migrated from: mp/transform/txfm_market_data_validation.mp

Joins current EOD prices with the previous day, computes percentage change,
and flags stale / outlier prices.
"""

from typing import Optional, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


def validate_market_data(
    df_current: DataFrame,
    df_previous: Optional[DataFrame],
    stale_threshold: float = 0.001,
    outlier_threshold: float = 0.20,
) -> Tuple[DataFrame, DataFrame]:
    """Validate EOD prices against the previous day.

    Reference: txfm_market_data_validation.mp lines 45-85.

    Returns
    -------
    (df_validated, df_flagged)
        *df_validated* contains VALID and NEW records.
        *df_flagged* contains OUTLIER records and stale-flagged records.
    """
    # Handle missing / empty previous file gracefully – all records are NEW
    previous_is_empty = (
        df_previous is None
        or df_previous.rdd.isEmpty()
    )

    if previous_is_empty:
        df_result = (
            df_current
            .withColumn("price_status", F.lit("NEW"))
            .withColumn("stale_flag", F.lit("0"))
        )
        # All records go to validated; none flagged
        df_validated = df_result
        df_flagged = df_result.limit(0)  # empty with same schema
        return df_validated, df_flagged

    # Prepare previous-day prices for join
    df_prev = df_previous.select(
        F.col("instrument_id").alias("prev_instrument_id"),
        F.col("close_price").cast(DecimalType(18, 8)).alias("prev_close_price"),
    ).dropDuplicates(["prev_instrument_id"])

    # Left outer join on instrument_id
    df_joined = df_current.join(
        df_prev,
        df_current["instrument_id"] == df_prev["prev_instrument_id"],
        "left",
    ).drop("prev_instrument_id")

    # Compute pct_change = abs((current - prev) / prev)
    df_joined = df_joined.withColumn(
        "pct_change",
        F.when(
            F.col("prev_close_price").isNotNull() & (F.col("prev_close_price") != 0),
            F.abs(
                (F.col("close_price").cast(DecimalType(18, 8)) - F.col("prev_close_price"))
                / F.col("prev_close_price")
            ),
        ).otherwise(F.lit(None).cast(DecimalType(18, 8))),
    )

    # Stale detection
    df_joined = df_joined.withColumn(
        "stale_flag",
        F.when(
            F.col("pct_change").isNotNull() & (F.col("pct_change") < stale_threshold),
            F.lit("1"),
        ).otherwise(F.lit("0")),
    )

    # Price status
    df_joined = df_joined.withColumn(
        "price_status",
        F.when(F.col("prev_close_price").isNull(), F.lit("NEW"))
        .when(F.col("pct_change") > outlier_threshold, F.lit("OUTLIER"))
        .otherwise(F.lit("VALID")),
    )

    # Drop helper columns
    df_result = df_joined.drop("prev_close_price", "pct_change")

    # Split: validated = VALID or NEW; flagged = OUTLIER or stale
    df_validated = df_result.filter(
        (F.col("price_status").isin("VALID", "NEW"))
        & (F.col("stale_flag") != "1")
    )

    df_flagged = df_result.filter(
        (F.col("price_status") == "OUTLIER") | (F.col("stale_flag") == "1")
    )

    return df_validated, df_flagged
