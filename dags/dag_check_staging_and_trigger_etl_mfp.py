"""Trigger the PostgreSQL-to-ClickHouse ETL when staging has enough rows."""
import logging
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

logger = logging.getLogger("airflow.task")

PG_CONN_ID = "postgres_mfp"
TARGET_DAG_ID = "etl_postgre_to_clickhouse_mfp"
STAGING_TABLE = "public.machine_operation_staging"
STAGING_THRESHOLD = 1000


@dag(
    dag_id="check_staging_and_trigger_etl_mfp",
    description="Check PostgreSQL staging every 15 minutes and trigger the ETL above 1000 rows",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    tags=["postgres", "staging", "trigger"],
)
def check_staging_and_trigger_etl_mfp():
    @task.branch
    def check_staging():
        result = PostgresHook(postgres_conn_id=PG_CONN_ID).get_first(
            f"SELECT COUNT(*) FROM {STAGING_TABLE}"
        )
        if result is None:
            raise RuntimeError(f"PostgreSQL returned no count for {STAGING_TABLE}")

        row_count = int(result[0])
        logger.info(
            "Staging row count: %d (trigger when greater than %d)",
            row_count,
            STAGING_THRESHOLD,
        )
        return "trigger_etl" if row_count >= STAGING_THRESHOLD else "skip_etl"

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_etl",
        trigger_dag_id=TARGET_DAG_ID,
        conf={},
        wait_for_completion=True,
    )
    skip_etl = EmptyOperator(task_id="skip_etl")

    check_staging() >> [trigger_etl, skip_etl]


check_staging_and_trigger_etl_mfp()
