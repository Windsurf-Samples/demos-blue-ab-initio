"""Airflow DAG for GMRD intraday market data refresh.

Migrated from scripts/run_intraday_refresh.ksh (72 lines).

Simple 3-step pipeline:
  ext_market_data -> txfm_market_data_validation -> ld_market_data_tdw

Schedule: every 2 hours, 07:00-18:00 London time
Batch ID prefix: INTRA_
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
    "retry_delay": timedelta(minutes=3),
}


def _generate_intraday_batch_id(**kwargs: object) -> str:
    """Generate intraday batch ID with INTRA_ prefix."""
    batch_id = datetime.utcnow().strftime("INTRA_%Y%m%d%H%M%S")
    ti = kwargs["ti"]
    ti.xcom_push(key="batch_id", value=batch_id)
    return batch_id


with DAG(
    dag_id="gmrd_intraday_refresh",
    default_args=default_args,
    description="GMRD Intraday Market Data Refresh",
    schedule_interval="0 7-18/2 * * 1-5",  # Every 2h, 07:00-18:00, Mon-Fri
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gmrd", "intraday", "market-data"],
    max_active_runs=1,
) as dag:

    generate_batch = PythonOperator(
        task_id="generate_batch_id",
        python_callable=_generate_intraday_batch_id,
    )

    ext_market_data = SparkSubmitOperator(
        task_id="ext_market_data",
        application="extract/ext_market_data.py",
        application_args=[
            "{{ var.value.gmrd_environment }}",
            "{{ ds }}",
            "{{ ti.xcom_pull(key='batch_id') }}",
        ],
        conf={
            "spark.jars": "terajdbc4.jar,ojdbc8.jar",
            "spark.sql.session.timeZone": "Europe/London",
        },
        name="gmrd-intraday-ext-market-data",
    )

    txfm_market_data = SparkSubmitOperator(
        task_id="txfm_market_data_validation",
        application="transform/txfm_market_data_validation.py",
        application_args=[
            "{{ var.value.gmrd_environment }}",
            "{{ ds }}",
            "{{ ti.xcom_pull(key='batch_id') }}",
        ],
        conf={
            "spark.jars": "terajdbc4.jar",
            "spark.sql.session.timeZone": "Europe/London",
        },
        name="gmrd-intraday-txfm-market-data",
    )

    ld_market_data = SparkSubmitOperator(
        task_id="ld_market_data_tdw",
        application="load/ld_market_data_tdw.py",
        application_args=[
            "{{ var.value.gmrd_environment }}",
            "{{ ds }}",
            "{{ ti.xcom_pull(key='batch_id') }}",
        ],
        conf={
            "spark.jars": "terajdbc4.jar",
            "spark.sql.session.timeZone": "Europe/London",
        },
        name="gmrd-intraday-ld-market-data",
    )

    generate_batch >> ext_market_data >> txfm_market_data >> ld_market_data
