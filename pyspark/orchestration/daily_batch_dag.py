"""Airflow DAG for the GMRD daily EOD batch.

Migrated from scripts/run_daily_batch.ksh (205 lines).

Dependency graph:
  Level 0: ext_counterparty
  Level 1: ext_trades_calypso, ext_trades_murex, ext_trades_summit (parallel)
  Level 2: ext_positions_multi, ext_market_data
  Level 3: txfm_counterparty_hierarchy, txfm_market_data_validation (parallel)
  Level 4: txfm_trade_enrichment, txfm_position_aggregation
  Level 5: ld_market_data_tdw, ld_counterparty_tdw
  Level 6: ld_trades_tdw, ld_positions_tdw
  Level 7: post_load_validation
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "gmrd-data-engineering",
    "depends_on_past": False,
    "email": ["gmrd-prod-alerts@group.internal"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _generate_batch_id(**kwargs: object) -> str:
    """Generate timestamp-based batch ID and push to XCom."""
    batch_id = datetime.utcnow().strftime("EOD_%Y%m%d%H%M%S")
    ti = kwargs["ti"]
    ti.xcom_push(key="batch_id", value=batch_id)
    return batch_id


def _spark_submit_task(
    dag: DAG,
    task_id: str,
    application: str,
    env: str = "{{ var.value.gmrd_environment }}",
) -> SparkSubmitOperator:
    """Create a SparkSubmitOperator for a PySpark job."""
    return SparkSubmitOperator(
        task_id=task_id,
        application=application,
        application_args=[
            env,
            "{{ ds }}",
            "{{ ti.xcom_pull(key='batch_id') }}",
        ],
        conf={
            "spark.jars": "terajdbc4.jar,ojdbc8.jar,jconn4.jar",
            "spark.sql.session.timeZone": "Europe/London",
        },
        name=f"gmrd-{task_id}",
        dag=dag,
    )


with DAG(
    dag_id="gmrd_daily_batch",
    default_args=default_args,
    description="GMRD Daily EOD Batch - Extract, Transform, Load pipeline",
    schedule_interval="30 17 * * 1-5",  # 17:30 London, Mon-Fri
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gmrd", "daily", "eod"],
    max_active_runs=1,
) as dag:

    # --- Generate Batch ID ---
    generate_batch = PythonOperator(
        task_id="generate_batch_id",
        python_callable=_generate_batch_id,
    )

    # --- Level 0: Counterparty extract ---
    ext_counterparty = _spark_submit_task(
        dag, "ext_counterparty", "extract/ext_counterparty.py",
    )

    # --- Level 1: Trade extracts (parallel) ---
    ext_trades_calypso = _spark_submit_task(
        dag, "ext_trades_calypso", "extract/ext_trades_calypso.py",
    )
    ext_trades_murex = _spark_submit_task(
        dag, "ext_trades_murex", "extract/ext_trades_murex.py",
    )
    ext_trades_summit = _spark_submit_task(
        dag, "ext_trades_summit", "extract/ext_trades_summit.py",
    )

    # --- Level 2: Position + Market data extracts ---
    ext_positions = _spark_submit_task(
        dag, "ext_positions_multi", "extract/ext_positions_multi.py",
    )
    ext_market_data = _spark_submit_task(
        dag, "ext_market_data", "extract/ext_market_data.py",
    )

    # --- Level 3: Transforms (parallel) ---
    txfm_counterparty = _spark_submit_task(
        dag, "txfm_counterparty_hierarchy",
        "transform/txfm_counterparty_hierarchy.py",
    )
    txfm_market_data = _spark_submit_task(
        dag, "txfm_market_data_validation",
        "transform/txfm_market_data_validation.py",
    )

    # --- Level 4: Dependent transforms ---
    txfm_trades = _spark_submit_task(
        dag, "txfm_trade_enrichment",
        "transform/txfm_trade_enrichment.py",
    )
    txfm_positions = _spark_submit_task(
        dag, "txfm_position_aggregation",
        "transform/txfm_position_aggregation.py",
    )

    # --- Level 5: Loads ---
    ld_market_data = _spark_submit_task(
        dag, "ld_market_data_tdw", "load/ld_market_data_tdw.py",
    )
    ld_counterparty = _spark_submit_task(
        dag, "ld_counterparty_tdw", "load/ld_counterparty_tdw.py",
    )

    # --- Level 6: Dependent loads ---
    ld_trades = _spark_submit_task(
        dag, "ld_trades_tdw", "load/ld_trades_tdw.py",
    )
    ld_positions = _spark_submit_task(
        dag, "ld_positions_tdw", "load/ld_positions_tdw.py",
    )

    # --- Level 7: Post-load validation ---
    post_validation = _spark_submit_task(
        dag, "post_load_validation",
        "orchestration/post_load_validation.py",
    )

    # ── Dependency graph ────────────────────────────────────────────────
    generate_batch >> ext_counterparty

    # Level 0 -> Level 1
    ext_counterparty >> [ext_trades_calypso, ext_trades_murex, ext_trades_summit]

    # Level 1 -> Level 2
    [ext_trades_calypso, ext_trades_murex, ext_trades_summit] >> ext_positions
    [ext_trades_calypso, ext_trades_murex, ext_trades_summit] >> ext_market_data

    # Level 2 -> Level 3
    ext_counterparty >> txfm_counterparty
    ext_market_data >> txfm_market_data

    # Level 3 -> Level 4
    [txfm_counterparty, txfm_market_data] >> txfm_trades
    txfm_market_data >> txfm_positions
    ext_positions >> txfm_positions

    # Level 4 -> Level 5
    txfm_market_data >> ld_market_data
    txfm_counterparty >> ld_counterparty

    # Level 5 -> Level 6
    ld_counterparty >> ld_trades
    txfm_trades >> ld_trades
    ld_market_data >> ld_positions
    txfm_positions >> ld_positions

    # Level 6 -> Level 7
    [ld_trades, ld_positions] >> post_validation
